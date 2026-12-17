/* The yucacl tile: the leader as a client of its Yuca block
   builders.  It keeps a session with each alive, picks the active one,
   sends it the leader state pack publishes (fd_yucacl_private.h),
   publishes what its config drives (fd_yucacl_fanout.c), hands its
   batches to verify while it builds the block (fd_yucacl_batch.c) and
   sends it their results (fd_yucacl_results.c). */

#define _GNU_SOURCE
#include "fd_yucacl_private.h"
#include "../metrics/fd_metrics.h"
#include "../topo/fd_topo.h"
#include "../topo/fd_dns_resolve.h"
#include "../keyguard/fd_keyload.h"
#include "../waker/fd_waker.h"
#include "../../discof/replay/fd_replay_tile.h"
#include "../../tango/fseq/fd_fseq.h"
#include "../../util/pod/fd_pod.h"

#include <errno.h>
#include <sys/epoll.h>
#include <linux/futex.h>   /* FUTEX_WAIT_BITSET (seccomp) */
#include <netinet/in.h>    /* SOL_TCP (seccomp) */
#include <netinet/tcp.h>   /* TCP_NODELAY (seccomp) */
#include "generated/fd_yucacl_tile_seccomp.h"

FD_FN_CONST static ulong
scratch_align( void ) {
  return fd_ulong_max( alignof(fd_yucacl_tile_t), fd_grpc_client_align() );
}

FD_FN_CONST static ulong
scratch_footprint( fd_topo_tile_t const * tile ) {
  (void)tile;
  ulong l = FD_LAYOUT_INIT;
  l = FD_LAYOUT_APPEND( l, alignof(fd_yucacl_tile_t), sizeof(fd_yucacl_tile_t) );
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    l = FD_LAYOUT_APPEND( l, fd_grpc_client_align(), fd_grpc_client_footprint( FD_YUCACL_BUF_MAX ) );
  }
  return FD_LAYOUT_FINI( l, scratch_align() );
}

long
fd_yucacl_now( fd_yucacl_tile_t const * ctx ) {
  return fd_clock_tile_now( ctx->clock );
}

/* fd_yucacl_epoll keeps a session's tcp_sock in the tile's inner epoll
   set, EPOLLOUT armed only while there is something to write or a
   connect in flight (an idle writable socket would keep the set ready).
   A closed socket left the set when it closed. */

static void
fd_yucacl_epoll( fd_yucacl_session_t * sess,
                 int                   epoll_fd ) {
  if( sess->tcp_sock<0 ) return;
  int want_out = !sess->tcp_sock_connected || fd_grpc_client_tx_pending( sess->grpc_client );
  if( FD_LIKELY( sess->sock_in_epoll && want_out==(int)sess->epoll_out_armed ) ) return;
  struct epoll_event ev = { .events = EPOLLIN | (want_out ? EPOLLOUT : 0U), .data.fd = sess->tcp_sock };
  int op = sess->sock_in_epoll ? EPOLL_CTL_MOD : EPOLL_CTL_ADD;
  if( FD_UNLIKELY( -1==epoll_ctl( epoll_fd, op, sess->tcp_sock, &ev ) ) ) {
    FD_LOG_ERR(( "epoll_ctl(%s,tcp_sock) failed (%i-%s)", op==EPOLL_CTL_ADD ? "ADD" : "MOD", errno, fd_io_strerror( errno ) ));
  }
  sess->sock_in_epoll   = 1;
  sess->epoll_out_armed = !!want_out;
}

static void
during_housekeeping( fd_yucacl_tile_t * ctx ) {
  fd_yucacl_client_housekeeping( ctx );
}

static long
next_deadline( fd_yucacl_tile_t * ctx ) {
  if( FD_UNLIKELY( ctx->restep_mask ) ) return 0L; /* now */
  long deadline = fd_long_min( ctx->next_step_deadline, ctx->block_poll_deadline );
  if( FD_UNLIKELY( deadline==LONG_MAX ) ) return LONG_MAX;
  return fd_clock_tile_wallclock_to_tickcount( ctx->clock, deadline );
}

/* fd_yucacl_result_step_due: the results queued since the last step
   go now, in one message per session for the burst the tile read, once
   no result link has another frag to read; or at once when a session
   has a full message queued, or when the tile is backpressured (it reads
   nothing until credits return, so the links would not drain).
   STEM_BURST is FD_YUCACL_DRAIN_MAX. */

static int
fd_yucacl_result_step_due( fd_yucacl_tile_t const *  ctx,
                           fd_stem_context_t const * stem ) {
  if( FD_LIKELY( !ctx->result_step_due ) ) return 0;
  if( FD_UNLIKELY( *stem->min_cr_avail<FD_YUCACL_DRAIN_MAX ) ) return 1;
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    if( FD_UNLIKELY( ctx->session[ i ].result_cnt>=FD_YUCACL_RESULTS_PER_MSG ) ) return 1;
  }
  return fd_yucacl_order_drained( ctx );
}

/* In performance mode the tile spins anyway, so it polls its inner
   epoll set itself, every FD_YUCACL_EPOLL_POLL_NS: waiting for the waker
   tile costs a scheduler wakeup of the waker's CPU for every message
   from a builder.  It never rearms, so its entry in the waker's outer
   set stays disarmed after the first wake and the waker never wakes for
   it again (its fseq word, left at 1, is not read).  In efficient mode
   the tile parks, and the waker wakes it (fd_waker.h).
   fd_yucacl_epoll_poll returns the sessions whose socket is ready, bit
   i the session i. */

#define FD_YUCACL_EPOLL_POLL_NS (2000L)

static ulong
fd_yucacl_epoll_poll( fd_yucacl_tile_t * ctx,
                      long               now_ticks ) {
  if( FD_LIKELY( now_ticks<ctx->epoll_poll_next ) ) return 0UL;
  ctx->epoll_poll_next = now_ticks+ctx->epoll_poll_ticks;
  struct epoll_event ev[ FD_YUCACL_SESSION_MAX ];
  int n = epoll_pwait( ctx->epoll_fd, ev, (int)FD_YUCACL_SESSION_MAX, 0, NULL );
  if( FD_UNLIKELY( n<0 ) ) {
    if( FD_LIKELY( errno==EINTR ) ) return 0UL;
    FD_LOG_ERR(( "epoll_pwait(epoll_fd) failed (%i-%s)", errno, fd_io_strerror( errno ) ));
  }
  ulong ready = 0UL;
  for( int k=0; k<n; k++ ) {
    for( ulong i=0UL; i<ctx->session_cnt; i++ ) ready |= fd_ulong_if( ev[ k ].data.fd==ctx->session[ i ].tcp_sock, 1UL<<i, 0UL );
  }
  return ready;
}

static void
before_credit( fd_yucacl_tile_t *  ctx,
               fd_stem_context_t * stem,
               int *               charge_busy ) {
  if( FD_UNLIKELY( fd_clock_tile_recal_due( ctx->clock ) ) ) fd_clock_tile_recal( ctx->clock );

  int   waker = !ctx->epoll_poll && fd_fseq_query( ctx->waker_fseq )==1UL;
  ulong ready = ctx->epoll_poll ? fd_yucacl_epoll_poll( ctx, stem->now ) : 0UL;
  long  now   = fd_yucacl_now( ctx );
  if( FD_UNLIKELY( now>=ctx->block_poll_deadline ) ) ctx->block_poll_deadline = LONG_MAX; /* after_credit polls, and arms it again */
  int   due   = now>=ctx->next_step_deadline || fd_yucacl_result_step_due( ctx, stem ) || fd_yucacl_txn_step_due( ctx );
  if( FD_LIKELY( !waker && !ready && !due && !ctx->restep_mask ) ) return;

  ctx->metrics.step[ waker ? FD_METRICS_ENUM_YUCACL_STEP_TRIGGER_V_WAKER_IDX :
                     ready ? FD_METRICS_ENUM_YUCACL_STEP_TRIGGER_V_POLL_IDX  :
                             FD_METRICS_ENUM_YUCACL_STEP_TRIGGER_V_DUE_IDX ]++;
  if( FD_LIKELY( waker ) ) fd_fseq_update( ctx->waker_fseq, 0UL ); /* clear first ... */
  /* A step that is due drives every session: what came due (a result,
     a frag, a deadline) may be any session's work.  Otherwise it drives
     the sessions whose socket the poll saw ready and those the last
     step made progress on (they may have more to do): the others have
     nothing to do but read nothing.  The waker does not say which
     socket is ready.  Only a step that drives every session sends the
     results queued: one that drives some leaves them due. */
  int   all    = waker || due;
  ulong active = ctx->active_idx;
  if( all ) ctx->result_step_due = ctx->txn_step_due = 0;
  ulong busy   = fd_yucacl_client_step( ctx, all ? ~0UL : ( ready | ctx->restep_mask ) );
  if( FD_UNLIKELY( ctx->active_idx!=active ) ) busy = ~0UL; /* the bundles waiting go to the new active session, which this step may not have driven */
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) fd_yucacl_epoll( &ctx->session[ i ], ctx->epoll_fd );
  if( FD_LIKELY( waker ) ) fd_waker_client_rearm( ctx->waker_client_idx ); /* ... rearm last */
  *charge_busy     = !!busy;
  ctx->restep_mask = busy;
  ctx->fanout_due  = 1;
  now = fd_yucacl_now( ctx );
  ctx->next_step_deadline = fd_long_min( fd_yucacl_client_next_deadline( ctx, now ), fd_yucacl_bundle_deadline( ctx, now ) );
  ctx->next_step_deadline = fd_long_min( ctx->next_step_deadline, fd_yucacl_report_deadline( ctx ) );
  ctx->next_step_deadline = fd_long_min( ctx->next_step_deadline, fd_yucacl_txn_deadline( ctx ) );
}

/* after_credit publishes what the step changed, with the credits for
   it, and steps again when the TPU grace ends; moves the block toward
   the active session or pack, polling while pack or gossip has yet to
   move on (a poll wakes the tile, it does not step the sessions); and
   hands queued batches to verify. */

#define FD_YUCACL_BLOCK_POLL_NS (20000L)

static void
after_credit( fd_yucacl_tile_t *  ctx,
              fd_stem_context_t * stem,
              int *               opt_poll_in,
              int *               charge_busy ) {
  if( FD_UNLIKELY( ctx->fanout_due ) ) {
    ctx->fanout_due = 0;
    *charge_busy |= fd_yucacl_fanout( ctx, fd_yucacl_client_config( ctx ), fd_yucacl_now( ctx ), stem );
    ctx->next_step_deadline = fd_long_min( ctx->next_step_deadline, fd_yucacl_fanout_deadline( ctx ) );
  }
  ctx->block_poll_deadline = fd_yucacl_block_own( ctx ) ? fd_yucacl_now( ctx )+FD_YUCACL_BLOCK_POLL_NS : LONG_MAX;
  if( FD_UNLIKELY( fd_yucacl_batch_drain( ctx, stem ) ) ) {
    *charge_busy = 1;
    *opt_poll_in = 0; /* more may wait: drain again before reading */
  }
}

static fd_yucacl_out_t
yucacl_out( fd_topo_t const *      topo,
            fd_topo_tile_t const * tile,
            char const *           name ) {
  ulong idx = fd_topo_find_tile_out_link( topo, tile, name, 0UL );
  if( idx==ULONG_MAX ) return (fd_yucacl_out_t){ .idx = ULONG_MAX };
  fd_topo_link_t const * link = &topo->links[ tile->out_link_id[ idx ] ];
  fd_wksp_t *            mem  = topo->workspaces[ topo->objs[ link->dcache_obj_id ].wksp_id ].wksp;
  ulong                  c0   = fd_dcache_compact_chunk0( mem, link->dcache );
  return (fd_yucacl_out_t){ .idx = idx, .mem = mem, .chunk0 = c0, .wmark = fd_dcache_compact_wmark( mem, link->dcache, link->mtu ), .chunk = c0 };
}

/* before_frag leaves a result in its link while its session's queue is
   full (fd_yucacl_result_hold).  Safe on every result link, all
   unreliable: pack, execle and motor never wait for the tile; pack stops
   publishing on its credit, and execle and motor would overrun a frag
   held past the link's depth, which FD_YUCACL_RESULT_HOLD_NS bounds.
   Of dedup_resolv it takes the leader's own transactions (sig 0: no
   bundle member, no builder's) the active builder gets a copy of
   (fd_yucacl_txn_wanted), and skips the rest unread.  Of replay_slot
   it reads only the next leader messages. */

static inline int
before_frag( fd_yucacl_tile_t * ctx,
             ulong              in_idx,
             ulong              seq,
             ulong              sig ) {
  if( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_TXN ) {
    ctx->txn_in_seq = seq+1UL;
    return sig || !fd_yucacl_txn_wanted( ctx );
  }
  if( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_REPLAY ) return sig!=REPLAY_SIG_NEXT_LEADER;
  if( FD_LIKELY( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_BUNDLE || !FD_YUCACL_SIG_IS_RESULT( sig ) ) ) return 0; /* yucacl_slot: sig 0 */
  if( FD_UNLIKELY( fd_yucacl_order_hold( ctx, in_idx, seq, sig ) ) ) return -1;
  return fd_yucacl_result_hold( ctx, in_idx, seq, FD_YUCACL_RESULT_SIG_GEN( sig ) );
}

/* The polled links: pack_yucacl, its frags leader states and results;
   bundle_yucacl, if there is one, its frags Jito bundles; execle_yucacl
   and poh_yucacl, their frags results; dedup_resolv, its frags the
   transactions dedup passed; yucacl_slot, its frags pack's counts
   of a leader slot.  All are unreliable: during_frag
   copies the frag, after_frag takes it unless it was overrun
   meanwhile, and the step forwards it: a leader state or a bundle at
   once, results and transactions once the burst they came in is read,
   a slot's report when it is due. */

static void
during_frag( fd_yucacl_tile_t * ctx,
             ulong              in_idx,
             ulong              seq,
             ulong              sig,
             ulong              chunk,
             ulong              sz,
             ulong              ctl ) {
  (void)seq; (void)ctl;
  ctx->result_rx_ok = 0;
  if( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_REPLAY ) {
    if( FD_UNLIKELY( chunk<ctx->replay_in_chunk0 || chunk>ctx->replay_in_wmark || sz!=sizeof(fd_replay_next_leader_t) ) ) {
      FD_LOG_ERR(( "replay_slot frag chunk %lu sz %lu corrupt, not in range [%lu,%lu]", chunk, sz, ctx->replay_in_chunk0, ctx->replay_in_wmark ));
    }
    fd_replay_next_leader_t const * next_leader = fd_chunk_to_laddr_const( ctx->replay_in_mem, chunk );
    ctx->next_leader_reset_slot = next_leader->slot;
    ctx->next_leader_slot       = next_leader->next_leader_slot;
    return;
  }
  if( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_TXN || ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_SLOT ) {
    int   is_txn = ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_TXN;
    if( FD_UNLIKELY( chunk<ctx->result_in_chunk0[ in_idx ] || chunk>ctx->result_in_wmark[ in_idx ] ||
                     ( is_txn ? sz>sizeof(ctx->txn_rx) : sz!=sizeof(fd_yucacl_slot_t) ) ) ) {
      FD_LOG_ERR(( "%s frag chunk %lu sz %lu corrupt, not in range [%lu,%lu]", is_txn ? "dedup_resolv" : "yucacl_slot",
                   chunk, sz, ctx->result_in_chunk0[ in_idx ], ctx->result_in_wmark[ in_idx ] ));
    }
    void const * src = fd_chunk_to_laddr_const( ctx->result_in_mem[ in_idx ], chunk );
    if( is_txn ) {
      fd_memcpy( ctx->txn_rx, src, sz );
      ctx->txn_rx_sz = sz;
    } else {
      fd_memcpy( &ctx->slot_rx, src, sizeof(fd_yucacl_slot_t) );
    }
    return;
  }
  if( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_RESULT ||
      ( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_PACK && FD_YUCACL_SIG_IS_RESULT( sig ) ) ) {
    if( FD_UNLIKELY( chunk<ctx->result_in_chunk0[ in_idx ] || chunk>ctx->result_in_wmark[ in_idx ] || sz!=sizeof(fd_yucacl_result_t) ) ) {
      FD_LOG_ERR(( "result frag chunk %lu sz %lu corrupt, not in range [%lu,%lu]", chunk, sz, ctx->result_in_chunk0[ in_idx ], ctx->result_in_wmark[ in_idx ] ));
    }
    ctx->result_rx    = *(fd_yucacl_result_t const *)fd_chunk_to_laddr_const( ctx->result_in_mem[ in_idx ], chunk );
    ctx->result_rx_ok = 1;
    return;
  }
  if( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_BUNDLE ) {
    if( FD_UNLIKELY( chunk<ctx->bundle_in_chunk0 || chunk>ctx->bundle_in_wmark || sz!=sizeof(fd_yucacl_bundle_t) ) ) {
      FD_LOG_WARNING(( "bundle_yucacl frag chunk %lu sz %lu corrupt, not in range [%lu,%lu]", chunk, sz, ctx->bundle_in_chunk0, ctx->bundle_in_wmark ));
      ctx->bundle_staged.txn_cnt = 0UL; /* after_frag drops it as malformed */
      return;
    }
    fd_memcpy( &ctx->bundle_staged, fd_chunk_to_laddr_const( ctx->bundle_in_mem, chunk ), sizeof(fd_yucacl_bundle_t) );
    return;
  }
  if( FD_UNLIKELY( chunk<ctx->pack_in_chunk0 || chunk>ctx->pack_in_wmark || sz!=sizeof(fd_yucacl_leader_state_t) ) ) {
    FD_LOG_ERR(( "chunk %lu %lu corrupt, not in range [%lu,%lu]", chunk, sz, ctx->pack_in_chunk0, ctx->pack_in_wmark ));
  }
  ctx->leader_state_rx = *(fd_yucacl_leader_state_t const *)fd_chunk_to_laddr_const( ctx->pack_in_mem, chunk );
}

static void
after_frag( fd_yucacl_tile_t *  ctx,
            ulong               in_idx,
            ulong               seq,
            ulong               sig,
            ulong               sz,
            ulong               tsorig,
            ulong               tspub,
            fd_stem_context_t * stem ) {
  (void)sz; (void)tsorig; (void)stem;
  if( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_TXN ) {
    fd_yucacl_txn_push( ctx, (fd_txn_m_t const *)ctx->txn_rx, ctx->txn_rx_sz ); /* the step: fd_yucacl_txn_step_due */
    return;
  }
  if( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_REPLAY ) {
    fd_yucacl_txn_next_leader( ctx, ctx->next_leader_reset_slot, ctx->next_leader_slot, fd_yucacl_now( ctx ) );
    ctx->next_step_deadline = fd_long_min( ctx->next_step_deadline, fd_yucacl_txn_deadline( ctx ) );
    return;
  }
  if( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_SLOT ) {
    fd_yucacl_report_slot( ctx, &ctx->slot_rx, fd_yucacl_now( ctx ) );
    ctx->next_step_deadline = fd_long_min( ctx->next_step_deadline, fd_yucacl_report_deadline( ctx ) );
    return;
  }
  if( FD_LIKELY( ctx->in_kind[ in_idx ]!=FD_YUCACL_IN_KIND_BUNDLE ) ) fd_yucacl_order_read( ctx, in_idx, seq, sig, tspub );
  /* Encoding reads txn_cnt members of the result's arrays: one over is
     a producer's bug (checked here, not in during_frag, where an
     overrun frag can be torn) */
  if( FD_UNLIKELY( ctx->result_rx_ok && ctx->result_rx.txn_cnt>FD_YUCACL_TXN_MAX ) ) {
    FD_LOG_ERR(( "result of batch %u holds %u transactions, over %lu", ctx->result_rx.seq_id, (uint)ctx->result_rx.txn_cnt, FD_YUCACL_TXN_MAX ));
  }
  if( ctx->result_rx_ok ) {
    fd_yucacl_result_enqueue( ctx, &ctx->result_rx );
    ctx->result_step_due = 1; /* step once the burst is read (fd_yucacl_result_step_due) */
    return;
  }
  if( ctx->in_kind[ in_idx ]==FD_YUCACL_IN_KIND_BUNDLE ) fd_yucacl_bundle_push( ctx, &ctx->bundle_staged );
  else                                                   fd_yucacl_client_leader_state( ctx, &ctx->leader_state_rx, fd_frag_meta_ts_decomp( tspub, fd_tickcount() ) );
  ctx->next_step_deadline = 0L; /* step now: send it */
}

static void
privileged_init( fd_topo_t const *      topo,
                 fd_topo_tile_t const * tile ) {
  void * scratch = fd_topo_obj_laddr( topo, tile->tile_obj_id );
  FD_SCRATCH_ALLOC_INIT( l, scratch );
  fd_yucacl_tile_t * ctx = FD_SCRATCH_ALLOC_APPEND( l, alignof(fd_yucacl_tile_t), sizeof(fd_yucacl_tile_t) );
  void * grpc_mem[ FD_YUCACL_SESSION_MAX ];
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    grpc_mem[ i ] = FD_SCRATCH_ALLOC_APPEND( l, fd_grpc_client_align(), fd_grpc_client_footprint( FD_YUCACL_BUF_MAX ) );
  }
  ulong scratch_top = FD_SCRATCH_ALLOC_FINI( l, scratch_align() );
  if( FD_UNLIKELY( scratch_top>(ulong)scratch+scratch_footprint( tile ) ) ) FD_LOG_ERR(( "scratch overflow" ));
  memset( ctx, 0, sizeof(fd_yucacl_tile_t) );
  fd_yucacl_client_init( ctx );
  ctx->active_idx          = ULONG_MAX;
  ctx->last_active_idx     = ULONG_MAX;
  ctx->block_poll_deadline = LONG_MAX;
  ctx->leader_state        = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX };

  ctx->bundle_stream_cnt = tile->yucacl.bundle_streams;
  if( FD_UNLIKELY( !ctx->bundle_stream_cnt || ctx->bundle_stream_cnt>FD_YUCACL_BUNDLE_STREAM_MAX ) ) {
    FD_LOG_ERR(( "[tiles.yucacl] bundle_streams=%lu out of range [1,%lu]", ctx->bundle_stream_cnt, FD_YUCACL_BUNDLE_STREAM_MAX ));
  }

  fd_memcpy( ctx->identity, fd_keyload_load( tile->yucacl.identity_key_path, 1 /* public key only */ ), 32UL );
  fd_base58_encode_32( ctx->identity, NULL, ctx->identity_b58 );

  uint rng_seed;
  if( FD_UNLIKELY( !fd_rng_secure( &rng_seed, sizeof(uint) ) ) ) FD_LOG_CRIT(( "fd_rng_secure failed" ));
  FD_TEST( fd_rng_join( fd_rng_new( ctx->rng, rng_seed, 0UL ) ) );

  if( FD_UNLIKELY( !tile->yucacl.builder_cnt || tile->yucacl.builder_cnt>FD_YUCACL_SESSION_MAX ) ) {
    FD_LOG_ERR(( "[tiles.yucacl] builders names %lu builders, it takes one or two", tile->yucacl.builder_cnt ));
  }
  ctx->session_cnt = tile->yucacl.builder_cnt;
  ctx->enabled     = 1;
  /* Both sessions get a gRPC client: set-yucacl may add the secondary */
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    fd_yucacl_session_t * sess = &ctx->session[ i ];
    sess->tile         = ctx;
    sess->idx          = i;
    sess->tcp_sock     = -1;
    sess->reset_reason = -1;

    ulong map_seed;
    if( FD_UNLIKELY( !fd_rng_secure( &map_seed, sizeof(ulong) ) ) ) FD_LOG_CRIT(( "fd_rng_secure failed" ));
    sess->grpc_client = fd_grpc_client_new( grpc_mem[ i ], &fd_yucacl_grpc_callbacks, sess->grpc_metrics, sess, FD_YUCACL_BUF_MAX, map_seed );
    FD_TEST( sess->grpc_client );
    fd_grpc_client_set_version( sess->grpc_client, fd_version_cstr, strlen( fd_version_cstr ) );
    if( i>=ctx->session_cnt ) continue;

    /* The builder is resolved once, here: the sandbox holds no resolver
       (set-yucacl resolves a new address in the command) */
    char const * url = tile->yucacl.builder[ i ];
    char hostname[ FD_FQDN_BUF_MAX ];
    int  https;
    fd_dns_peer_parse( url, "tiles.yucacl.builders", hostname, &sess->builder_port, &https );
    if( FD_UNLIKELY( https ) ) FD_LOG_ERR(( "[tiles.yucacl] builders `%s`: the builder speaks plaintext gRPC, not https", url ));
    if( FD_UNLIKELY( !fd_dns_resolve_address( hostname, &sess->builder_ip4 ) ) ) {
      FD_LOG_ERR(( "[tiles.yucacl] builders `%s`: cannot resolve `%s`", url, hostname ));
    }
    if( FD_UNLIKELY( !fd_yucacl_builder_addr_ok( sess->builder_ip4, sess->builder_port ) ) ) {
      FD_LOG_ERR(( "[tiles.yucacl] builders `%s`: " FD_IP4_ADDR_FMT " is no builder address (0.0.0.0, multicast or broadcast)",
                   url, FD_IP4_ADDR_FMT_ARGS( sess->builder_ip4 ) ));
    }
    fd_cstr_ncpy( sess->url, url, sizeof(sess->url) );
    fd_grpc_client_set_authority( sess->grpc_client, hostname, strlen( hostname ), fd_ushort_bswap( sess->builder_port ) );
  }
  /* A builder ends the older of two sessions of one validator: two
     names for one builder would have the sessions replace each other */
  if( FD_UNLIKELY( ctx->session_cnt==2UL &&
                   ctx->session[ 0 ].builder_ip4 ==ctx->session[ 1 ].builder_ip4 &&
                   ctx->session[ 0 ].builder_port==ctx->session[ 1 ].builder_port ) ) {
    FD_LOG_ERR(( "[tiles.yucacl] builders `%s` and `%s` are the same builder " FD_IP4_ADDR_FMT ":%hu",
                 tile->yucacl.builder[ 0 ], tile->yucacl.builder[ 1 ],
                 FD_IP4_ADDR_FMT_ARGS( ctx->session[ 0 ].builder_ip4 ), fd_ushort_bswap( ctx->session[ 0 ].builder_port ) ));
  }
}

static void
unprivileged_init( fd_topo_t const *      topo,
                   fd_topo_tile_t const * tile ) {
  if( FD_UNLIKELY( tile->kind_id!=0UL ) ) FD_LOG_ERR(( "there can only be one yucacl tile" ));

  fd_yucacl_tile_t * ctx = fd_topo_obj_laddr( topo, tile->tile_obj_id );
  fd_clock_tile_init( ctx->clock );

  ulong sign_in_idx  = fd_topo_find_tile_in_link ( topo, tile, "sign_yucacl", 0UL );
  ulong sign_out_idx = fd_topo_find_tile_out_link( topo, tile, "yucacl_sign", 0UL );
  if( FD_UNLIKELY( sign_in_idx==ULONG_MAX || sign_out_idx==ULONG_MAX ) ) FD_LOG_ERR(( "missing the yucacl_sign or sign_yucacl link" ));
  fd_topo_link_t const * sign_in  = &topo->links[ tile->in_link_id [ sign_in_idx  ] ];
  fd_topo_link_t const * sign_out = &topo->links[ tile->out_link_id[ sign_out_idx ] ];
  fd_sleep_t * sleep = NULL;
  if( FD_UNLIKELY( topo->sleep_obj_id!=ULONG_MAX ) ) {
    sleep = fd_sleep_join( fd_topo_obj_laddr( topo, topo->sleep_obj_id ) );
    FD_TEST( sleep );
  }
  FD_TEST( fd_keyguard_client_join( fd_keyguard_client_new( ctx->keyguard_client,
                                                            sign_out->mcache, sign_out->dcache,
                                                            sign_in->mcache,  sign_in->dcache,
                                                            sign_out->mtu,    sign_in->mtu,
                                                            sleep, sign_out->id,
                                                            fd_topo_find_link_consumer( topo, sign_out ) ) ) );

  ulong pack_in_idx = fd_topo_find_tile_in_link( topo, tile, "pack_yucacl", 0UL );
  if( FD_UNLIKELY( pack_in_idx==ULONG_MAX ) ) FD_LOG_ERR(( "missing the pack_yucacl link" ));
  fd_topo_link_t const * pack_in = &topo->links[ tile->in_link_id[ pack_in_idx ] ];
  ctx->pack_in_mem    = topo->workspaces[ topo->objs[ pack_in->dcache_obj_id ].wksp_id ].wksp;
  ctx->pack_in_chunk0 = fd_dcache_compact_chunk0( ctx->pack_in_mem, pack_in->dcache );
  ctx->pack_in_wmark  = fd_dcache_compact_wmark ( ctx->pack_in_mem, pack_in->dcache, pack_in->mtu );

  /* The polled ins, numbered as the stem numbers them: pack_yucacl,
     bundle_yucacl if there is one, the results of execle and motor,
     dedup_resolv, yucacl_slot and replay_slot */
  ctx->bundle_in_idx = ULONG_MAX;
  for( ulong i=0UL, polled=0UL; i<tile->in_cnt; i++ ) {
    if( !tile->in_link_poll[ i ] ) continue;
    fd_topo_link_t const * link = &topo->links[ tile->in_link_id[ i ] ];
    FD_TEST( polled<FD_YUCACL_IN_MAX );
    fd_wksp_t * mem = topo->workspaces[ topo->objs[ link->dcache_obj_id ].wksp_id ].wksp;
    ctx->result_in_mem   [ polled ] = mem;
    ctx->result_in_mcache[ polled ] = link->mcache;
    ctx->result_in_src   [ polled ] = !strcmp( link->name, "execle_yucacl" ) ? FD_YUCACL_SRC_EXECLE :
                                      !strcmp( link->name, "poh_yucacl"    ) ? FD_YUCACL_SRC_MOTOR  : FD_YUCACL_SRC_PACK;
    ctx->result_in_chunk0[ polled ] = fd_dcache_compact_chunk0( mem, link->dcache );
    ctx->result_in_wmark [ polled ] = fd_dcache_compact_wmark ( mem, link->dcache, link->mtu );
    if( !strcmp( link->name, "execle_yucacl" ) || !strcmp( link->name, "poh_yucacl" ) ) {
      FD_TEST( link->mtu==sizeof(fd_yucacl_result_t) );
      ctx->in_kind[ polled ] = FD_YUCACL_IN_KIND_RESULT;
    } else if( !strcmp( link->name, "bundle_yucacl" ) ) {
      ctx->in_kind[ polled ] = FD_YUCACL_IN_KIND_BUNDLE;
      FD_TEST( link->mtu==sizeof(fd_yucacl_bundle_t) );
      ctx->bundle_in_idx    = polled;
      ctx->bundle_in_mem    = topo->workspaces[ topo->objs[ link->dcache_obj_id ].wksp_id ].wksp;
      ctx->bundle_in_chunk0 = fd_dcache_compact_chunk0( ctx->bundle_in_mem, link->dcache );
      ctx->bundle_in_wmark  = fd_dcache_compact_wmark ( ctx->bundle_in_mem, link->dcache, link->mtu );
      ctx->result_in_mcache[ polled ] = NULL;
    } else if( !strcmp( link->name, "dedup_resolv" ) ) {
      FD_TEST( link->mtu<=sizeof(ctx->txn_rx) );
      ctx->in_kind[ polled ]          = FD_YUCACL_IN_KIND_TXN;
      ctx->txn_in_mcache              = link->mcache;
      ctx->result_in_mcache[ polled ] = NULL; /* no result link */
    } else if( !strcmp( link->name, "yucacl_slot" ) ) {
      FD_TEST( link->mtu==sizeof(fd_yucacl_slot_t) );
      ctx->in_kind[ polled ]          = FD_YUCACL_IN_KIND_SLOT;
      ctx->result_in_mcache[ polled ] = NULL;
    } else if( !strcmp( link->name, "replay_slot" ) ) {
      FD_TEST( link->mtu>=sizeof(fd_replay_next_leader_t) );
      ctx->in_kind[ polled ]          = FD_YUCACL_IN_KIND_REPLAY;
      ctx->replay_in_mem              = mem;
      ctx->replay_in_chunk0           = ctx->result_in_chunk0[ polled ];
      ctx->replay_in_wmark            = ctx->result_in_wmark [ polled ];
      ctx->result_in_mcache[ polled ] = NULL;
    } else {
      FD_TEST( !strcmp( link->name, "pack_yucacl" ) );
      ctx->in_kind[ polled ] = FD_YUCACL_IN_KIND_PACK;
    }
    polled++;
    ctx->in_cnt = polled;
  }

  /* What a slot report takes from the bundle and execle tiles: their
     metrics, in the workspace every tile joins */
  ulong bundle_idx = fd_topo_find_tile( topo, "bundle", 0UL );
  if( FD_LIKELY( bundle_idx!=ULONG_MAX ) ) {
    FD_TEST( topo->tiles[ bundle_idx ].metrics );
    ctx->bundle_metrics = fd_metrics_tile( topo->tiles[ bundle_idx ].metrics );
  }
  for( ulong i=0UL; i<topo->tile_cnt; i++ ) {
    if( strcmp( topo->tiles[ i ].name, "execle" ) ) continue;
    FD_TEST( ctx->execle_cnt<FD_YUCACL_IN_MAX && topo->tiles[ i ].metrics );
    ctx->execle_metrics[ ctx->execle_cnt++ ] = fd_metrics_tile( topo->tiles[ i ].metrics );
  }

  ctx->keyswitch = fd_keyswitch_join( fd_topo_obj_laddr( topo, tile->id_keyswitch_obj_id ) );
  FD_TEST( ctx->keyswitch );

  ulong ctl_obj_id = fd_pod_query_ulong( topo->props, "yucacl_ctl", ULONG_MAX );
  FD_TEST( ctl_obj_id!=ULONG_MAX );
  ctx->ctl = fd_topo_obj_laddr( topo, ctl_obj_id );

  ctx->waker_client_idx = tile->waker_client_idx;
  FD_TEST( ctx->waker_client_idx!=ULONG_MAX );
  ctx->waker_fseq = fd_fseq_join( fd_topo_obj_laddr( topo, tile->waker_fseq_obj_id ) );
  FD_TEST( ctx->waker_fseq );
  ctx->epoll_fd         = FD_WAKER_INNER_FD( ctx->waker_client_idx );
  ctx->epoll_poll       = topo->sleep_obj_id==ULONG_MAX;
  ctx->epoll_poll_ticks = (long)( (double)FD_YUCACL_EPOLL_POLL_NS*fd_tempo_tick_per_ns( NULL ) );

  ctx->verify_out = yucacl_out( topo, tile, "yucacl_verify" );
  if( FD_UNLIKELY( ctx->verify_out.idx==ULONG_MAX ) ) FD_LOG_ERR(( "missing the yucacl_verify link" ));
  ulong status_obj_id = fd_pod_query_ulong( topo->props, "yucacl_status", ULONG_MAX );
  ulong gen_obj_id    = fd_pod_query_ulong( topo->props, "yucacl_gen",    ULONG_MAX );
  FD_TEST( status_obj_id!=ULONG_MAX && gen_obj_id!=ULONG_MAX );
  ctx->status = fd_fseq_join( fd_topo_obj_laddr( topo, status_obj_id ) );
  ctx->gen    = fd_fseq_join( fd_topo_obj_laddr( topo, gen_obj_id    ) );
  FD_TEST( ctx->status && ctx->gen );
  fd_yucacl_block_init( ctx );

  /* The block engine's builder report: without the bundle tile there is
     none, and none is waited for (pack has no tip crank) */
  ulong fee_obj_id = fd_pod_query_ulong( topo->props, "yucacl_fee", ULONG_MAX );
  ctx->fee = fee_obj_id==ULONG_MAX ? NULL : fd_fseq_app_laddr_const( fd_fseq_join( fd_topo_obj_laddr( topo, fee_obj_id ) ) );

  ctx->gossip_out = yucacl_out( topo, tile, "yucacl_gossip" );
  ctx->shred_out  = yucacl_out( topo, tile, "yucacl_shred"  );
  if( FD_LIKELY( ctx->gossip_out.idx!=ULONG_MAX ) ) {
    ulong gossip_idx = fd_topo_find_tile( topo, "gossip", 0UL );
    FD_TEST( gossip_idx!=ULONG_MAX );
    fd_topo_tile_t const * gossip = &topo->tiles[ gossip_idx ];
    ulong                  in_idx = fd_topo_find_tile_in_link( topo, gossip, "yucacl_gossip", 0UL );
    FD_TEST( in_idx!=ULONG_MAX );
    ctx->gossip_fseq = fd_fseq_join( fd_topo_obj_laddr( topo, gossip->in_link_fseq_obj_id[ in_idx ] ) );
    FD_TEST( ctx->gossip_fseq );
  }
}

static ulong
populate_allowed_seccomp( fd_topo_t const *      topo,
                          fd_topo_tile_t const * tile,
                          ulong                  out_cnt,
                          struct sock_filter *   out ) {
  (void)topo;
  populate_sock_filter_policy_fd_yucacl_tile( out_cnt, out,
                                              (uint)fd_log_private_logfile_fd(),
                                              (uint)FD_WAKER_INNER_FD( tile->waker_client_idx ),
                                              (uint)FD_WAKER_OUTER_FD );
  return sock_filter_policy_fd_yucacl_tile_instr_cnt;
}

static ulong
populate_allowed_fds( fd_topo_t const *      topo,
                      fd_topo_tile_t const * tile,
                      ulong                  out_fds_cnt,
                      int *                  out_fds ) {
  (void)topo;
  if( FD_UNLIKELY( out_fds_cnt<4UL ) ) FD_LOG_ERR(( "out_fds_cnt %lu", out_fds_cnt ));
  ulong out_cnt = 0UL;
  out_fds[ out_cnt++ ] = 2; /* stderr */
  if( FD_LIKELY( -1!=fd_log_private_logfile_fd() ) ) out_fds[ out_cnt++ ] = fd_log_private_logfile_fd();
  out_fds[ out_cnt++ ] = FD_WAKER_OUTER_FD;
  out_fds[ out_cnt++ ] = FD_WAKER_INNER_FD( tile->waker_client_idx );
  return out_cnt;
}

#define STEM_BURST (FD_YUCACL_DRAIN_MAX) /* after_credit publishes at most one frag to each of yucacl_gossip and yucacl_shred, and FD_YUCACL_DRAIN_MAX to yucacl_verify */
#define STEM_LAZY  ((long)10e6)

#define STEM_CALLBACK_CONTEXT_TYPE  fd_yucacl_tile_t
#define STEM_CALLBACK_CONTEXT_ALIGN alignof(fd_yucacl_tile_t)

#define STEM_CALLBACK_DURING_HOUSEKEEPING during_housekeeping
#define STEM_CALLBACK_NEXT_DEADLINE       next_deadline
#define STEM_CALLBACK_METRICS_WRITE       fd_yucacl_metrics_write
#define STEM_CALLBACK_BEFORE_CREDIT       before_credit
#define STEM_CALLBACK_AFTER_CREDIT        after_credit
#define STEM_CALLBACK_BEFORE_FRAG         before_frag
#define STEM_CALLBACK_DURING_FRAG         during_frag
#define STEM_CALLBACK_AFTER_FRAG          after_frag

#include "../stem/fd_stem.c"

fd_topo_run_tile_t fd_tile_yucacl = {
  .name                     = "yucacl",
  .populate_allowed_seccomp = populate_allowed_seccomp,
  .populate_allowed_fds     = populate_allowed_fds,
  .scratch_align            = scratch_align,
  .scratch_footprint        = scratch_footprint,
  .privileged_init          = privileged_init,
  .unprivileged_init        = unprivileged_init,
  .run                      = stem_run,
  .rlimit_file_cnt          = 64,
  .keep_host_networking     = 1,
  .allow_connect            = 1
};
