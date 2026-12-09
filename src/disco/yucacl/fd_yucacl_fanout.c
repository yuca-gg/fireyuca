/* fd_yucacl_fanout.c publishes what the active session's config drives
   (see fd_yucacl_private.h): the active builder's TPU for gossip to advertise, kept through a 5 s
   grace with no active session (none while disabled), and its shred
   receivers. */

#include "fd_yucacl_private.h"
#include "../../tango/fseq/fd_fseq.h"
#include "../../util/net/fd_ip4.h"

/* fd_yucacl_sock_parse parses s into out (network byte order).  Returns
   0 unless its address is a non-zero IPv4, neither multicast nor
   broadcast, and its port in [1,port_max]. */

static int
fd_yucacl_sock_parse( yuca_types_Socket const * s,
                      uint                      port_max,
                      fd_ip4_port_t *           out ) {
  uint ip4;
  if( FD_UNLIKELY( !fd_cstr_to_ip4_addr( s->ip, &ip4 ) || !ip4 || fd_ip4_addr_is_mcast( ip4 ) || fd_ip4_addr_is_bcast( ip4 ) ||
                   !s->port || s->port>port_max ) ) return 0;
  *out = (fd_ip4_port_t){ .addr = ip4, .port = fd_ushort_bswap( (ushort)s->port ) };
  return 1;
}

static void
fd_yucacl_publish( fd_yucacl_out_t *   out,
                   fd_stem_context_t * stem,
                   ulong               sz ) {
  fd_stem_publish( stem, out->idx, 0UL, out->chunk, sz, 0UL, 0UL, fd_frag_meta_ts_comp( fd_tickcount() ) );
  out->chunk = fd_dcache_compact_next( out->chunk, sz, out->chunk0, out->wmark );
}

/* fd_yucacl_fanout_tpu decides the TPU gossip advertises and publishes
   it when it changes.  The builder's TPU and TPU forwards come as base
   ports: gossip advertises the QUIC ports at +6, so they top out at
   USHORT_MAX-6. */

static int
fd_yucacl_fanout_tpu( fd_yucacl_tile_t *            ctx,
                      yuca_types_YucaConfig const * cfg,
                      long                          now,
                      fd_stem_context_t *           stem ) {
  fd_ip4_port_t tpu     = ctx->adv_tpu;
  fd_ip4_port_t tpu_fwd = ctx->adv_tpu_fwd;
  fd_ip4_port_t t, f;
  int valid = cfg &&
              cfg->has_tpu_sock     && fd_yucacl_sock_parse( &cfg->tpu_sock,     USHORT_MAX-6U, &t ) &&
              cfg->has_tpu_fwd_sock && fd_yucacl_sock_parse( &cfg->tpu_fwd_sock, USHORT_MAX-6U, &f );
  if( FD_LIKELY( valid ) ) {
    tpu          = t;
    tpu_fwd      = f;
    ctx->adv_cfg = cfg;
  }
  /* An invalid TPU from the session the advert came from keeps it (a
     session's last valid TPU stays); from another session it is no
     builder to advertise.  Disabled (set-yucacl), there is no grace:
     this validator's own TPU at once. */
  if( FD_LIKELY( valid || ( cfg && cfg==ctx->adv_cfg ) ) ) {
    ctx->tpu_grace_start = 0L;
  } else if( tpu.addr && !ctx->enabled ) {
    tpu                  = (fd_ip4_port_t){ .l = 0UL };
    tpu_fwd              = (fd_ip4_port_t){ .l = 0UL };
    ctx->tpu_grace_start = 0L;
    FD_LOG_NOTICE(( "yucacl: disabled; advertising this validator's own TPU" ));
  } else if( tpu.addr ) {
    if( FD_UNLIKELY( !ctx->tpu_grace_start ) ) ctx->tpu_grace_start = now;
    if( FD_UNLIKELY( now-ctx->tpu_grace_start>=FD_YUCACL_TPU_GRACE_NS ) ) {
      tpu                  = (fd_ip4_port_t){ .l = 0UL };
      tpu_fwd              = (fd_ip4_port_t){ .l = 0UL };
      ctx->tpu_grace_start = 0L;
      ctx->metrics.tpu_grace_expired++;
      FD_LOG_WARNING(( "yucacl: no active builder for %.1f s; advertising this validator's own TPU", (double)FD_YUCACL_TPU_GRACE_NS/1e9 ));
    }
  }

  if( FD_LIKELY( tpu.l==ctx->adv_tpu.l && tpu_fwd.l==ctx->adv_tpu_fwd.l ) ) return 0;
  ctx->adv_tpu     = tpu;
  ctx->adv_tpu_fwd = tpu_fwd;
  if( tpu.addr ) {
    FD_LOG_NOTICE(( "yucacl: advertising the builder's TPU " FD_IP4_ADDR_FMT ":%hu, forwards " FD_IP4_ADDR_FMT ":%hu",
                    FD_IP4_ADDR_FMT_ARGS( tpu.addr ),     fd_ushort_bswap( tpu.port ),
                    FD_IP4_ADDR_FMT_ARGS( tpu_fwd.addr ), fd_ushort_bswap( tpu_fwd.port ) ));
  }
  if( FD_UNLIKELY( ctx->gossip_out.idx==ULONG_MAX ) ) return 0;

  fd_yucacl_gossip_t * msg = fd_chunk_to_laddr( ctx->gossip_out.mem, ctx->gossip_out.chunk );
  msg->tpu     = tpu;
  msg->tpu_fwd = tpu_fwd;
  ctx->gossip_target = fd_seq_inc( stem->seqs[ ctx->gossip_out.idx ], 1UL );
  fd_yucacl_publish( &ctx->gossip_out, stem, sizeof(fd_yucacl_gossip_t) );
  return 1;
}

/* fd_yucacl_fanout_shred publishes cfg's shred receivers, without
   duplicates, when they change. */

static int
fd_yucacl_fanout_shred( fd_yucacl_tile_t *            ctx,
                        yuca_types_YucaConfig const * cfg,
                        fd_stem_context_t *           stem ) {
  fd_ip4_port_t sock[ FD_YUCACL_SHRED_SOCK_MAX ];
  ulong         cnt = 0UL;
  for( ulong i=0UL; cfg && i<(ulong)cfg->shred_socks_count; i++ ) {
    fd_ip4_port_t s;
    if( FD_UNLIKELY( !fd_yucacl_sock_parse( &cfg->shred_socks[ i ], USHORT_MAX, &s ) ) ) continue;
    int dup = 0;
    for( ulong j=0UL; j<cnt; j++ ) dup |= sock[ j ].l==s.l;
    if( FD_LIKELY( !dup ) ) sock[ cnt++ ] = s;
  }

  if( FD_LIKELY( cnt==ctx->shred_cnt && fd_memeq( sock, ctx->shred_sock, cnt*sizeof(fd_ip4_port_t) ) ) ) return 0;
  ctx->shred_cnt = cnt;
  fd_memcpy( ctx->shred_sock, sock, cnt*sizeof(fd_ip4_port_t) );
  FD_LOG_NOTICE(( "yucacl: sending this validator's shreds to %lu builder shred receivers", cnt ));
  if( FD_UNLIKELY( ctx->shred_out.idx==ULONG_MAX ) ) return 0;

  fd_yucacl_shred_t * msg = fd_chunk_to_laddr( ctx->shred_out.mem, ctx->shred_out.chunk );
  msg->cnt = cnt;
  fd_memcpy( msg->sock, sock, cnt*sizeof(fd_ip4_port_t) );
  fd_yucacl_publish( &ctx->shred_out, stem, sizeof(fd_yucacl_shred_t) );
  return 1;
}

int
fd_yucacl_fanout( fd_yucacl_tile_t *            ctx,
                  yuca_types_YucaConfig const * cfg,
                  long                          now,
                  fd_stem_context_t *           stem ) {
  int busy = fd_yucacl_fanout_tpu( ctx, cfg, now, stem );
  return fd_yucacl_fanout_shred( ctx, cfg, stem ) | busy;
}

long
fd_yucacl_fanout_deadline( fd_yucacl_tile_t const * ctx ) {
  return ctx->tpu_grace_start ? ctx->tpu_grace_start+FD_YUCACL_TPU_GRACE_NS : LONG_MAX;
}

ulong
fd_yucacl_tpu_advert( fd_yucacl_tile_t const * ctx ) {
  if( !ctx->adv_tpu.addr ) return FD_YUCACL_ADVERT_OWN;
  /* the fseq boot value, ULONG_MAX, is behind any target */
  if( ctx->gossip_fseq && !fd_seq_ge( fd_fseq_query( ctx->gossip_fseq ), ctx->gossip_target ) ) return FD_YUCACL_ADVERT_PENDING;
  return FD_YUCACL_ADVERT_BUILDER;
}
