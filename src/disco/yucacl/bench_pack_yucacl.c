/* bench_pack_yucacl: what fd_pack costs per transaction on the paths the
   Yuca client mode touches.  CI runs it with the defaults, about 2 s,
   for its checks; its numbers mean something only on a quiet machine.

     txn      N independent transactions, inserted and scheduled (stock)
     bundle1  N one transaction Block Engine bundles (stock)
     bundle5  N/5 five transaction Block Engine bundles (stock)
     client1  N one transaction Yuca batches, client mode (peek,
              hint, YUCA_ONLY|YUCA_READY), as the pack tile does
     client5  N/5 five transaction atomic Yuca batches, client mode
     client1+stale  client1 behind 1024 one transaction Block Engine
              bundles pending in pack, which the candidate walks past on
              every peek (before the builder's takeover deleted them and
              kept the later ones apart)
     client1+kept   client1 with 1024 Block Engine bundles kept while the
              builder owns the block (fd_pack_set_yucacl_owned)
     emptyc+stale   N client mode peeks and schedule attempts with no
              batch pending, behind the 1024 bundles of client1+stale
              (per attempt)
     emptyc+kept    the same with the bundles of client1+kept
     delhit   fd_pack_delete_transaction of N pending signatures
     delmiss  fd_pack_delete_transaction of N absent signatures
     empty    N schedule attempts with nothing pending (per attempt)
     emptyh   the same through the hinted entry the pack tile calls

   and what the pack tile (fd_pack_tile.c's callbacks, two execle tiles)
   costs per transaction from its resolv frag to its execle done:

     tile         local transactions, no yucacl tile
     tile+yucacl  local transactions with the yucacl tile, not in client
                  mode (motor reports none of them on executed_txn)
     tile-client1 one transaction Yuca batches in client mode, each
                  reported on executed_txn
     tile-client5 five transaction atomic Yuca batches, likewise
     idle         one credit loop iteration while not leader
     idle+yucacl  the same with the yucacl tile
     client-blocked  one credit loop iteration in client mode, leader,
                  with the tip crank up to date and the head batch
                  waiting on a batch in flight that writes its account,
                  one execle idle (checks the crank is not checked again
                  on every iteration)

   and what the search for a batch to run ahead of a head that waits on
   a conflict costs (fd_pack_yucacl_peek_overtake, per search: the pack
   tile makes one per change, not per iteration, see client-blocked),
   with the whole window of FD_PACK_YUCACL_OVERTAKE_BATCH_MAX batches
   behind the head, each sharing only its last account with the head:

     overtake1-none   one transaction batches, none free
     overtake1-last   the same, the last one free
     overtake5-none   five transaction batches, none free
     overtake5-last   the same, the last one free

   and, with the yucacl tile, the memory it adds and what encoding a
   results message for the builder costs (row results).

   Without fd_pack_yucacl.h (upstream) the yucacl rows are skipped, so
   the same file compares the stock paths of both trees.  Prints, per
   row, the minimum and the median over the rounds of ns per transaction
   for the insert and the schedule (or delete) phases.

   Usage: bench_pack_yucacl [--rounds R] [--txn N] [--only ROW] */

#include "../pack/fd_pack_tile.c"
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
#include "fd_yucacl_private.h"
#include "fd_yucacl_results.c"
#endif
#include <stdlib.h>

#define DEPTH (8192UL)

static uchar metrics_scratch[ FD_METRICS_FOOTPRINT( 0 ) ] __attribute__((aligned(FD_METRICS_ALIGN)));
static fd_rng_t   _rng[1];
static fd_txn_e_t out[ MAX_TXN_PER_MICROBLOCK ] __attribute__((aligned(4096))); /* page aligned in both trees: its .bss offset alone moved the schedule rows */
static double     tick_per_ns;
static char const * only; /* the one row to run, NULL for all */
static ulong        be_pending; /* Block Engine bundles left pending across rounds */

/* make_txn: a legacy transaction of signer i (its only writable
   account), a SetComputeUnitLimit, a SetComputeUnitPrice and a
   SetLoadedAccountsDataSizeLimit */

static void
make_txn( fd_txn_p_t * txnp,
          ulong        i ) {
  uchar *    p      = txnp->payload;
  uchar *    p_base = p;
  fd_txn_t * t      = TXN( txnp );

  *(p++) = (uchar)1;
  memset( p, 'g', FD_TXN_SIGNATURE_SZ );
  fd_memcpy( p, &i, sizeof(ulong) );
  p += FD_TXN_SIGNATURE_SZ;
  t->transaction_version   = FD_TXN_VLEGACY;
  t->signature_cnt         = 1;
  t->signature_off         = 1;
  t->message_off           = FD_TXN_SIGNATURE_SZ+1UL;
  t->readonly_signed_cnt   = 0;
  t->readonly_unsigned_cnt = 1;
  t->acct_addr_cnt         = 2;
  t->acct_addr_off         = FD_TXN_SIGNATURE_SZ+1UL;
  *p = 's'+0x80; fd_memcpy( p+1, &i, sizeof(ulong) ); memset( p+9, 'S', FD_TXN_ACCT_ADDR_SZ-9 ); p += FD_TXN_ACCT_ADDR_SZ;
  fd_memcpy( p, FD_COMPUTE_BUDGET_PROGRAM_ID, FD_TXN_ACCT_ADDR_SZ ); p += FD_TXN_ACCT_ADDR_SZ;

  t->recent_blockhash_off         = 0;
  t->addr_table_lookup_cnt        = 0;
  t->addr_table_adtl_writable_cnt = 0;
  t->addr_table_adtl_cnt          = 0;
  t->instr_cnt                    = 3;

  uint  compute        = 10000U;
  ulong rewards_per_cu = 1000UL+i;
  t->instr[ 0 ] = (fd_txn_instr_t){ .program_id = 1, .data_sz = 5, .acct_off = (ushort)(p-p_base), .data_off = (ushort)(p-p_base) };
  *p = 2; fd_memcpy( p+1, &compute, sizeof(uint) ); p += 5UL;
  t->instr[ 1 ] = (fd_txn_instr_t){ .program_id = 1, .data_sz = 9, .acct_off = (ushort)(p-p_base), .data_off = (ushort)(p-p_base) };
  *p = 3; fd_memcpy( p+1, &rewards_per_cu, sizeof(ulong) ); p += 9UL;
  uint  loaded_sz      = 32768U;
  t->instr[ 2 ] = (fd_txn_instr_t){ .program_id = 1, .data_sz = 5, .acct_off = (ushort)(p-p_base), .data_off = (ushort)(p-p_base) };
  *p = 4; fd_memcpy( p+1, &loaded_sz, sizeof(uint) ); p += 5UL;

  txnp->payload_sz = (ushort)(p-p_base);
  txnp->flags      = 0U;
  txnp->source_tpu = FD_TXN_M_TPU_SOURCE_QUIC;
}

static fd_pack_limits_t const limits[1] = {{
  .max_cost_per_block           = 48000000UL,
  .max_write_cost_per_acct      = 12000000UL,
  .max_data_bytes_per_block     = ULONG_MAX/2UL,
  .max_txn_per_microblock       = MAX_TXN_PER_MICROBLOCK,
  .max_microblocks_per_block    = 1UL<<16,
  .max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK,
}};

#define MODE_TXN     (0)
#define MODE_BUNDLE  (1)
#define MODE_CLIENT  (2)
#define MODE_DELHIT  (3)
#define MODE_DELMISS (4)
#define MODE_EMPTY   (5)
#define MODE_EMPTYH  (6)
#define MODE_EMPTYC  (7)

/* round inserts txn_cnt transactions (in groups of grp) and schedules,
   or deletes, them all.  Returns the insert and the second phase ticks. */

static void
round1( fd_pack_t * pack,
        int         mode,
        ulong       txn_cnt,
        ulong       grp,
        ulong       id0,
        long *      ins_ticks,
        long *      run_ticks ) {
  uchar meta = 0;
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
  if( mode==MODE_EMPTYC ) {
    /* As the pack tile peeks and schedules in client mode with nothing
       of the builder's pending */
    int flags = FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_TXN|FD_PACK_SCHEDULE_YUCA_ONLY;
    long t0 = fd_tickcount();
    for( ulong i=0UL; i<txn_cnt; i++ ) {
      ulong hint;
      FD_TEST( !fd_pack_peek_bundle_candidate( pack, 1, &hint ) );
      FD_TEST( !fd_pack_schedule_next_microblock_with_bundle_hint( pack, 1500000UL, 0UL, flags, hint, out ) );
    }
    *ins_ticks = 0L; *run_ticks = fd_tickcount()-t0;
    (void)id0; (void)meta;
    return;
  }
#endif
  if( mode==MODE_EMPTY || mode==MODE_EMPTYH ) {
    /* An attempt with nothing pending, as the pack tile makes for each
       idle execle tile while leader (EMPTYH: through the hinted entry,
       with no hint, as the pack tile calls it) */
    int flags = FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_TXN;
    long t0 = fd_tickcount();
    for( ulong i=0UL; i<txn_cnt; i++ ) {
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
      if( mode==MODE_EMPTYH ) { FD_TEST( !fd_pack_schedule_next_microblock_with_bundle_hint( pack, 1500000UL, 0UL, flags, ULONG_MAX, out ) ); continue; }
#endif
      FD_TEST( !fd_pack_schedule_next_microblock( pack, 1500000UL, 0UL, flags, out ) );
    }
    *ins_ticks = 0L; *run_ticks = fd_tickcount()-t0;
    (void)id0; (void)meta;
    return;
  }
  long t0 = fd_tickcount();
  for( ulong i=0UL; i<txn_cnt; i+=grp ) {
    ulong deleted;
    if( mode==MODE_TXN || mode>=MODE_DELHIT ) {
      fd_txn_e_t * spot = fd_pack_insert_txn_init( pack );
      make_txn( spot->txnp, id0+i );
      FD_TEST( fd_pack_insert_txn_fini( pack, spot, 1000UL, &deleted )>=0 );
    } else {
      fd_txn_e_t * _bundle[ FD_PACK_MAX_TXN_PER_BUNDLE ];
      fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, grp );
      for( ulong j=0UL; j<grp; j++ ) {
        make_txn( bundle[ j ]->txnp, id0+i+j );
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
        if( mode==MODE_CLIENT ) {
          bundle[ j ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_YUCA;
          bundle[ j ]->yucacl = (fd_txn_yucacl_t){ .seq_id = (uint)(id0+i), .scheduler_gen = 1, .batch_idx = (uchar)j, .revert_on_error = (uchar)(grp>1UL) };
        }
#endif
      }
      FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, grp, 1000UL, 0, mode==MODE_CLIENT ? NULL : &meta, &deleted )>=0 );
    }
    FD_TEST( !deleted );
  }
  long t1 = fd_tickcount();

  if( mode==MODE_DELHIT || mode==MODE_DELMISS ) {
    for( ulong i=0UL; i<txn_cnt; i++ ) {
      fd_ed25519_sig_t sig;
      memset( sig, 'g', FD_TXN_SIGNATURE_SZ );
      ulong id = mode==MODE_DELHIT ? id0+i : ULONG_MAX-i;
      fd_memcpy( sig, &id, sizeof(ulong) );
      FD_TEST( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)sig )==(mode==MODE_DELHIT ? 1UL : 0UL) );
    }
    long t2 = fd_tickcount();
    if( mode==MODE_DELMISS ) for( ulong i=0UL; i<txn_cnt; i++ ) {
      fd_ed25519_sig_t sig;
      memset( sig, 'g', FD_TXN_SIGNATURE_SZ );
      ulong id = id0+i;
      fd_memcpy( sig, &id, sizeof(ulong) );
      FD_TEST( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)sig )==1UL );
    }
    *ins_ticks = t1-t0; *run_ticks = t2-t1;
    return;
  }

  fd_pack_set_initializer_bundles_ready( pack );
  ulong scheduled = 0UL;
  int   flags     = mode==MODE_TXN ? FD_PACK_SCHEDULE_TXN : FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_TXN;
  while( scheduled<txn_cnt ) {
    ulong cnt;
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
    if( mode==MODE_CLIENT ) {
      ulong hint;
      FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint ) );
      cnt = fd_pack_schedule_next_microblock_with_bundle_hint( pack, 1500000UL, 0UL,
              flags|FD_PACK_SCHEDULE_YUCA_ONLY|FD_PACK_SCHEDULE_YUCA_READY, hint, out );
    } else
#endif
    cnt = fd_pack_schedule_next_microblock( pack, 1500000UL, 0UL, flags, out );
    FD_TEST( mode==MODE_TXN ? !!cnt : cnt==grp );
    scheduled += cnt;
    fd_pack_microblock_complete( pack, 0UL );
  }
  long t2 = fd_tickcount();
  fd_pack_end_block( pack );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==be_pending );
  *ins_ticks = t1-t0; *run_ticks = t2-t1;
}

/* The pack tile ********************************************************/

#define T_BANKS      (2UL)
#define T_LINK_DEPTH (128UL)
#define T_OUT_EXECLE (0UL) /* and 1 */
#define T_OUT_POH    (2UL)
#define T_OUT_YUCACL (3UL)
#define T_OUT_CNT    (4UL)
#define T_IN_RESOLV  (0UL)
#define T_IN_REPLAY  (1UL)
#define T_IN_EXEC    (2UL)
#define T_BH         (100UL)
#define T_STRIDE     (fd_ulong_align_up( FD_TPU_RESOLVED_MTU, FD_CHUNK_ALIGN ))
#define T_FRAG( i )  ( t_frags + fd_ulong_align_up( sizeof(fd_became_leader_t), FD_CHUNK_ALIGN ) + (i)*T_STRIDE )

#define TILE_STOCK   (0) /* no yucacl tile */
#define TILE_YUCACL  (1) /* with the yucacl tile, not in client mode */
#define TILE_CLIENT  (2) /* client mode */

static void *            t_mcache_mem[ T_OUT_CNT ];
static fd_frag_meta_t *  t_mcaches [ T_OUT_CNT ];
static uchar *           t_bases   [ T_OUT_CNT ];
static ulong             t_seqs    [ T_OUT_CNT ];
static ulong             t_rx      [ T_OUT_CNT ];
static ulong             t_depths  [ T_OUT_CNT ];
static ulong             t_cr_avail[ T_OUT_CNT ];
static int               t_reliable[ T_OUT_CNT ];
static ulong             t_min_cr_avail;
static fd_stem_context_t tstem[1];
static fd_pack_ctx_t *   tctx;
static void *            t_pack_mem;
static void *            t_scratch;
static ulong             t_execle_current[ T_BANKS ];
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
static ulong             t_status;
static ulong             t_gen;
#endif
static uchar *           t_frags;    /* a became leader frag, then the resolv frags of a round, T_STRIDE apart */
static uchar             t_sig[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN))); /* an executed_txn frag (as large as any frag, for the compiler) */
static ulong             t_slot;
static ulong             t_mb_cnt;   /* microblocks the timed rounds published */

static fd_pack_out_ctx_t
tlink_new( ulong idx,
           ulong mtu ) {
  t_mcache_mem[ idx ] = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( T_LINK_DEPTH, 0UL ) );
  t_mcaches[ idx ] = fd_mcache_join( fd_mcache_new( t_mcache_mem[ idx ], T_LINK_DEPTH, 0UL, 0UL ) );
  FD_TEST( t_mcaches[ idx ] );
  ulong data_sz = fd_dcache_req_data_sz( mtu, T_LINK_DEPTH, 1UL, 1 );
  t_bases[ idx ] = aligned_alloc( fd_dcache_align(), fd_ulong_align_up( fd_dcache_footprint( data_sz, 0UL ), fd_dcache_align() ) );
  uchar * dcache = fd_dcache_join( fd_dcache_new( t_bases[ idx ], data_sz, 0UL ) );
  FD_TEST( dcache );
  t_seqs[ idx ] = 0UL; t_rx[ idx ] = 0UL; t_depths[ idx ] = T_LINK_DEPTH; t_cr_avail[ idx ] = ULONG_MAX; t_reliable[ idx ] = 0;
  ulong chunk0 = fd_dcache_compact_chunk0( t_bases[ idx ], dcache );
  return (fd_pack_out_ctx_t){ .mem = (fd_wksp_t *)t_bases[ idx ], .chunk0 = chunk0, .chunk = chunk0,
                              .wmark = fd_dcache_compact_wmark( t_bases[ idx ], dcache, mtu ), .out_idx = idx };
}

static void
t_frag( ulong        in_idx,
        ulong        sig,
        void const * data,
        ulong        sz ) {
  /* the frag in place, as the stem hands it from the in's dcache */
  tctx->in[ in_idx ] = (fd_pack_in_ctx_t){ .mem = (fd_wksp_t *)t_frags, .chunk0 = 0UL, .wmark = ULONG_MAX>>8 };
  ulong chunk = (ulong)( (uchar const *)data-t_frags )>>FD_CHUNK_LG_SZ;
  during_frag( tctx, in_idx, 0UL, sig, chunk, sz, 0UL );
  after_frag( tctx, in_idx, 0UL, sig, sz, 0UL, 0UL, tstem );
}

static __attribute__((noinline)) void /* the same call in both trees */
t_credit( void ) {
  int charge_busy = 0;
  int poll_in     = 1;
  before_credit( tctx, tstem, &charge_busy );
  after_credit( tctx, tstem, &poll_in, &charge_busy );
}

static void
t_become_leader( ulong slot ) {
  fd_became_leader_t * bl = (fd_became_leader_t *)t_frags;
  memset( bl, 0, sizeof(fd_became_leader_t) );
  long now = fd_log_wallclock();
  bl->slot                                     = slot;
  bl->slot_start_ns                            = now;
  bl->slot_end_ns                              = now+(long)600e9; /* the bench ends a slot itself */
  bl->block_height                             = T_BH;
  bl->max_microblocks_in_slot                  = 1UL<<16;
  bl->ticks_per_slot                           = 64UL;
  bl->tick_duration_ns                         = 6250000UL;
  bl->hashcnt_per_tick                         = 2UL;
  bl->limits.slot_max_cost                     = 48000000UL;
  bl->limits.slot_max_write_cost_per_acct      = 12000000UL;
  bl->limits.slot_max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK;
  bl->limits.slot_max_data_shreds              = 1UL<<20;
  t_frag( T_IN_REPLAY, REPLAY_SIG_BECAME_LEADER, bl, sizeof(fd_became_leader_t) );
  FD_TEST( tctx->leader_slot==slot );
  tctx->pacer->t_end = fd_tickcount(); /* every execle tile enabled at once */
}

static void
tile_new( int mode ) {
  tctx = aligned_alloc( alignof(fd_pack_ctx_t), fd_ulong_align_up( sizeof(fd_pack_ctx_t), alignof(fd_pack_ctx_t) ) );
  FD_TEST( tctx );
  memset( tctx, 0, sizeof(fd_pack_ctx_t) );
  fd_pack_ctx_t * ctx = tctx;

  ulong footprint = fd_pack_footprint( DEPTH, 1UL, T_BANKS, limits );
  t_pack_mem = aligned_alloc( fd_pack_align(), fd_ulong_align_up( footprint, fd_pack_align() ) );
  FD_TEST( t_pack_mem );
  ctx->pack                     = fd_pack_join( fd_pack_new( t_pack_mem, DEPTH, 1UL, T_BANKS, limits, NULL, 0UL, _rng ) );
  fd_pack_set_rotation_end_ns( ctx->pack, LONG_MAX ); /* until became_leader sets it */
  ctx->rng                      = _rng;
  ctx->strategy                 = FD_PACK_STRATEGY_PERF;
  ctx->max_pending_transactions = DEPTH;
  ctx->leader_slot              = ULONG_MAX;
  ctx->max_shreds_per_block     = ULONG_MAX;
  ctx->execle_cnt               = T_BANKS;
  ctx->execle_idle_bitset       = (1UL<<T_BANKS)-1UL;
  ctx->metric_state_begin       = fd_tickcount();
  fd_clock_tile_init( ctx->clock );
  for( ulong i=0UL; i<T_BANKS; i++ ) {
    t_execle_current[ i ]    = ULONG_MAX;
    ctx->execle_current[ i ] = &t_execle_current[ i ];
    ctx->execle_out[ i ]     = tlink_new( T_OUT_EXECLE+i, MAX_MICROBLOCK_SZ );
  }
  ctx->poh_out = tlink_new( T_OUT_POH, sizeof(fd_done_packing_t) );
  fd_histf_join( fd_histf_new( ctx->schedule_duration, 1UL, 2UL ) );
  fd_histf_join( fd_histf_new( ctx->no_sched_duration, 1UL, 2UL ) );
  fd_histf_join( fd_histf_new( ctx->insert_duration,   1UL, 2UL ) );
  fd_histf_join( fd_histf_new( ctx->complete_duration, 1UL, 2UL ) );
  ctx->in_kind[ T_IN_RESOLV ] = IN_KIND_RESOLV;
  ctx->in_kind[ T_IN_REPLAY ] = IN_KIND_REPLAY;
  ctx->in_kind[ T_IN_EXEC   ] = IN_KIND_EXECUTED_TXN;

#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
  /* What pack_tile_yucacl_init sets up, with or without the yucacl tile */
  fd_topo_tile_t tile = { .pack = { .yucacl_enabled = mode!=TILE_STOCK, .max_pending_transactions = DEPTH } };
  ulong scratch_sz = pack_tile_yucacl_scratch_footprint( 0UL, &tile );
  t_scratch = aligned_alloc( 4096UL, fd_ulong_align_up( fd_ulong_max( scratch_sz, 1UL ), 4096UL ) );
  FD_TEST( t_scratch && pack_tile_yucacl_scratch_new( ctx, &tile, (ulong)t_scratch, 1UL )<=scratch_sz );
  ctx->yucacl_out               = (fd_pack_out_ctx_t){ .out_idx = ULONG_MAX };
  ctx->yucacl_last_leader_state = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX };
  ctx->yucacl_evicted_cnt       = fd_pack_bundle_evicted_cnt( ctx->pack );
  if( mode!=TILE_STOCK ) {
    ctx->yucacl_out = tlink_new( T_OUT_YUCACL, fd_ulong_max( sizeof(fd_yucacl_leader_state_t), sizeof(fd_yucacl_result_t) ) );
    t_status = 0UL;
    t_gen    = 0UL;
    ctx->yucacl_status = &t_status;
    ctx->yucacl_gen    = &t_gen;
    ctx->yucacl_out_cons = &t_seqs[ T_OUT_YUCACL ]; /* a yucacl tile that keeps up */
  }
#else
  (void)mode;
#endif

  t_min_cr_avail = ULONG_MAX;
  *tstem = (fd_stem_context_t){ .mcaches = t_mcaches, .seqs = t_seqs, .depths = t_depths, .cr_avail = t_cr_avail,
                                .min_cr_avail = &t_min_cr_avail, .out_reliable = t_reliable };
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
  if( mode==TILE_CLIENT ) {
    /* The yucacl tile gives the block to the builder in generation 1,
       and pack takes it between leader slots */
    t_gen = (1UL<<1)|1UL;
    t_credit();
    FD_TEST( t_gen==(1UL<<1) && ctx->yucacl_ownership_gen==1 );
    t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE;
    t_credit();
    FD_TEST( ctx->yucacl_override );
  }
#endif
  t_slot = 10UL;
}

/* tile_delete frees what tile_new allocated */

static void
tile_delete( void ) {
  for( ulong i=0UL; i<T_OUT_CNT; i++ ) {
    free( t_mcache_mem[ i ] ); t_mcache_mem[ i ] = NULL;
    free( t_bases     [ i ] ); t_bases     [ i ] = NULL;
  }
  free( t_scratch  ); t_scratch  = NULL;
  free( t_pack_mem ); t_pack_mem = NULL;
  free( tctx       ); tctx       = NULL;
}

/* t_prepare writes the round's txn_cnt resolv frags, in groups of grp
   (a Yuca batch in client mode) */

static void
t_prepare( int   mode,
           ulong txn_cnt,
           ulong grp,
           ulong id0 ) {
  for( ulong i=0UL; i<txn_cnt; i++ ) {
    fd_txn_m_t * m = (fd_txn_m_t *)T_FRAG( i );
    memset( m, 0, sizeof(fd_txn_m_t) );
    fd_txn_p_t txnp[1];
    make_txn( txnp, id0+i );
    m->payload_sz = txnp->payload_sz;
    m->source_tpu = FD_TXN_M_TPU_SOURCE_QUIC;
    fd_memcpy( fd_txn_m_payload( m ), txnp->payload, txnp->payload_sz );
    fd_txn_t const * t = TXN( txnp );
    m->txn_t_sz = (ushort)fd_txn_footprint( t->instr_cnt, t->addr_table_lookup_cnt );
    fd_memcpy( fd_txn_m_txn_t( m ), t, m->txn_t_sz );
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
    if( mode==TILE_CLIENT ) {
      ulong seq_id = id0+i-(i%grp);
      m->source_tpu = FD_TXN_M_TPU_SOURCE_YUCA;
      m->yucacl = (fd_txn_m_yucacl_t){
        .bundle_id         = grp>1UL ? seq_id+1UL : 0UL,
        .bundle_txn_cnt    = grp>1UL && !(i%grp) ? grp : 0UL,
        .max_schedule_slot = t_slot,
        .seq_id            = (uint)seq_id,
        .scheduler_gen     = 5,
        .ownership_gen     = 1,
        .txn_cnt           = (uchar)grp,
        .batch_idx         = (uchar)(i%grp),
        .revert_on_error   = (uchar)(grp>1UL)
      };
    }
#else
    (void)mode; (void)grp;
#endif
  }
}

/* tile_round: one leader slot of txn_cnt transactions, from their
   resolv frags (*ins_ticks) to every microblock done, with the
   executed_txn frags motor sends with the yucacl tile, one per Yuca
   transaction (*run_ticks) */

static void
tile_round( int    mode,
            ulong  txn_cnt,
            ulong  grp,
            ulong  id0,
            long * ins_ticks,
            long * run_ticks ) {
  t_prepare( mode, txn_cnt, grp, id0 );
  t_become_leader( t_slot );

  long t0 = fd_tickcount();
  for( ulong i=0UL; i<txn_cnt; i++ ) {
    fd_txn_m_t * m = (fd_txn_m_t *)T_FRAG( i );
    t_frag( T_IN_RESOLV, T_BH, m, fd_txn_m_realized_footprint( m, 1, 0 ) );
  }
  long t1 = fd_tickcount();
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==txn_cnt );

  ulong done = 0UL;
  for( ulong spin=0UL; done<txn_cnt; spin++ ) {
    FD_TEST( spin<64UL*txn_cnt );
    tctx->skip_cnt = 0L;
    t_credit();
    for( ulong b=0UL; b<T_BANKS; b++ ) {
      while( t_rx[ b ]!=t_seqs[ b ] ) {
        fd_frag_meta_t const * meta = t_mcaches[ b ] + fd_mcache_line_idx( t_rx[ b ], T_LINK_DEPTH );
        fd_txn_e_t const * mb = fd_chunk_to_laddr_const( t_bases[ b ], meta->chunk );
        ulong cnt = (meta->sz-sizeof(fd_microblock_execle_trailer_t))/sizeof(fd_txn_e_t);
        t_rx[ b ]++;
        t_execle_current[ b ] = tctx->execle_expect[ b ];
        if( mode==TILE_CLIENT ) {
          for( ulong j=0UL; j<cnt; j++ ) {
            fd_memcpy( t_sig, mb[ j ].txnp->payload+1UL, 64UL );
            tctx->in[ T_IN_EXEC ] = (fd_pack_in_ctx_t){ .mem = (fd_wksp_t *)t_sig, .chunk0 = 0UL, .wmark = 1UL };
            during_frag( tctx, T_IN_EXEC, 0UL, 0UL, 0UL, 64UL, 0UL );
            after_frag( tctx, T_IN_EXEC, 0UL, 0UL, 64UL, 0UL, 0UL, tstem );
          }
        }
        done += cnt;
        t_mb_cnt++;
      }
    }
  }
  long t2 = fd_tickcount();
  FD_TEST( done==txn_cnt && !fd_pack_avail_txn_cnt( tctx->pack ) );
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
  FD_TEST( !tctx->yucacl_work_cnt );
#endif
  t_slot++;
  *ins_ticks = t1-t0; *run_ticks = t2-t1;
}

#ifdef FD_PACK_SCHEDULE_YUCA_ONLY

/* footprints logs the memory the yucacl tile adds: the tile's scratch,
   pack's, and the data and metadata of each new link, with the default
   execle_tile_count of 2 */

static ulong
link_sz( ulong depth,
         ulong mtu,
         ulong burst ) {
  return fd_dcache_footprint( fd_dcache_req_data_sz( mtu, depth, burst, 1 ), 0UL ) + fd_mcache_footprint( depth, 0UL );
}

static void
footprints( void ) {
  ulong tile_sz = sizeof(fd_yucacl_tile_t) + FD_YUCACL_SESSION_MAX*fd_grpc_client_footprint( FD_YUCACL_BUF_MAX );
  fd_topo_tile_t tile = { .pack = { .yucacl_enabled = 1, .max_pending_transactions = 65524UL } };
  ulong pack_sz = pack_tile_yucacl_scratch_footprint( 0UL, &tile );
  struct { char const * name; ulong cnt; ulong sz; } l[] = {
    { "yucacl_sign",   1UL, link_sz( 128UL,                  FD_KEYGUARD_YUCA_AUTH_SZ,                                                         1UL                    ) },
    { "sign_yucacl",   1UL, link_sz( 128UL,                  64UL,                                                                             1UL                    ) },
    { "pack_yucacl",   1UL, link_sz( FD_YUCACL_RESULT_DEPTH, fd_ulong_max( sizeof(fd_yucacl_leader_state_t), sizeof(fd_yucacl_result_t) ), 1UL                    ) },
    { "yucacl_verify", 1UL, link_sz( FD_YUCACL_VERIFY_DEPTH, FD_TPU_PARSED_MTU,                                                                FD_YUCACL_VERIFY_BURST ) },
    { "execle_yucacl", 2UL, link_sz( FD_YUCACL_RESULT_DEPTH, sizeof(fd_yucacl_result_t),                                                       1UL                    ) },
    { "poh_yucacl",    1UL, link_sz( FD_YUCACL_RESULT_DEPTH, sizeof(fd_yucacl_result_t),                                                       1UL                    ) },
    { "executed_txn",  1UL, link_sz( FD_YUCACL_RESULT_DEPTH, FD_TXN_SIGNATURE_SZ,                                                              1UL                    ) },
    { "yucacl_gossip", 1UL, link_sz( 128UL,                  sizeof(fd_yucacl_gossip_t),                                                       1UL                    ) },
    { "yucacl_shred",  1UL, link_sz( 128UL,                  sizeof(fd_yucacl_shred_t),                                                        1UL                    ) },
    { "bundle_yucacl", 1UL, link_sz( 128UL,                  sizeof(fd_yucacl_bundle_t),                                                       1UL                    ) },
  };
  ulong total = tile_sz + pack_sz;
  FD_LOG_NOTICE(( "yucacl tile scratch %lu bytes (fd_yucacl_tile_t %lu, gRPC clients %lu)", tile_sz, sizeof(fd_yucacl_tile_t), FD_YUCACL_SESSION_MAX*fd_grpc_client_footprint( FD_YUCACL_BUF_MAX ) ));
  FD_LOG_NOTICE(( "pack yucacl scratch %lu bytes (work %lu x %lu, result %lu)", pack_sz, pack_tile_yucacl_work_max( &tile ), sizeof(pack_yucacl_work_t), sizeof(fd_yucacl_result_t) ));
  for( ulong i=0UL; i<sizeof(l)/sizeof(l[0]); i++ ) {
    FD_LOG_NOTICE(( "link %-13s x%lu %9lu bytes", l[ i ].name, l[ i ].cnt, l[ i ].sz ));
    total += l[ i ].cnt*l[ i ].sz;
  }
  FD_LOG_NOTICE(( "total %lu bytes", total ));
}

/* bench_results: the yucacl tile encoding a results message of
   FD_YUCACL_RESULTS_PER_MSG results, as fd_yucacl_results_send does,
   committed batches of txn_cnt transactions or refused ones */

static void
bench_results( ulong txn_cnt,
               int   committed,
               ulong rounds ) {
  fd_yucacl_tile_t * ctx = aligned_alloc( alignof(fd_yucacl_tile_t), fd_ulong_align_up( sizeof(fd_yucacl_tile_t), alignof(fd_yucacl_tile_t) ) );
  FD_TEST( ctx );
  memset( ctx, 0, sizeof(fd_yucacl_tile_t) );
  fd_yucacl_session_t * sess = &ctx->session[ 0 ];
  sess->tile       = ctx;
  sess->result_cnt = FD_YUCACL_RESULTS_PER_MSG;
  for( ulong i=0UL; i<FD_YUCACL_RESULTS_PER_MSG; i++ ) {
    fd_yucacl_result_t * res = &sess->result[ i ];
    *res = fd_yucacl_result_base( (uint)(1000000UL+i), 1, 400000000UL, (uchar)txn_cnt );
    if( committed ) {
      res->execution_success = 1U;
      for( ulong j=0UL; j<txn_cnt; j++ ) {
        res->sanitize_success[ j ] = 1U;
        res->consumed_cus[ j ] = 150000U+(uint)j; res->feepayer_balance[ j ] = 123456789012UL+j; res->loaded_accounts_data_size[ j ] = 1048576U;
      }
    } else {
      res->scheduling_error = yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT;
    }
    sess->residence[ res->seq_id & (FD_YUCACL_RESIDENCE_CNT-1UL) ] = (fd_yucacl_residence_t){ .seq_id = res->seq_id, .scheduler_gen = 1, .rx_ns = 1L };
  }
  long best = LONG_MAX; ulong sz = 0UL;
  for( ulong r=0UL; r<rounds+2UL; r++ ) {
    long t0 = fd_tickcount();
    sz = fd_yucacl_results_encode( sess, FD_YUCACL_RESULTS_PER_MSG, 1000000000L, ctx->result_pb, sizeof(ctx->result_pb) );
    FD_TEST( sz );
    long dt = fd_tickcount()-t0;
    if( r>=2UL ) best = fd_long_min( best, dt );
  }
  FD_LOG_NOTICE(( "results %s x%lu txn: %lu results, %lu bytes, best %.1f us/message, %.0f ns/result",
                  committed ? "committed" : "refused  ", txn_cnt, FD_YUCACL_RESULTS_PER_MSG, sz,
                  (double)best/tick_per_ns/1e3, (double)best/tick_per_ns/(double)FD_YUCACL_RESULTS_PER_MSG ));
  free( ctx );
}

#endif

/* bench_idle: the pack tile's credit loop (before_credit, after_credit)
   while not leader, nothing pending, per iteration */

static void
bench_idle( char const * name,
            int          mode,
            ulong        iter_cnt,
            ulong        rounds ) {
  if( only && strcmp( only, name ) ) return;
  tile_new( mode );
  long best = LONG_MAX;
  for( ulong r=0UL; r<rounds+2UL; r++ ) {
    long t0 = fd_tickcount();
    for( ulong i=0UL; i<iter_cnt; i++ ) t_credit();
    long dt = fd_tickcount()-t0;
    if( r>=2UL ) best = fd_long_min( best, dt );
  }
  FD_LOG_NOTICE(( "%-12s best %.2f ns/iteration", name, (double)best/tick_per_ns/(double)iter_cnt ));
  tile_delete();
}

#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
/* bench_blocked: the client-blocked row */

static void
bench_blocked( char const * name,
               ulong        iter_cnt,
               ulong        rounds ) {
  if( only && strcmp( only, name ) ) return;
  tile_new( TILE_CLIENT );
  fd_pack_ctx_t * ctx = tctx;

  /* The tip crank on, and the config up to date for the block engine's
     report once the slot opens */
  static uchar const tdp[ 32 ] = { 1 }, tpp[ 32 ] = { 2 }, auth[ 32 ] = { 3 };
  ctx->crank->enabled = 1;
  memset( ctx->crank->identity_pubkey->b, 0x11, 32UL );
  memset( ctx->crank->vote_pubkey->b,     0x22, 32UL );
  FD_TEST( fd_bundle_crank_gen_init( ctx->crank->gen, (fd_acct_addr_t const *)tdp, (fd_acct_addr_t const *)tpp,
                                     (fd_acct_addr_t const *)ctx->crank->vote_pubkey->b, (fd_acct_addr_t const *)auth, "balanced", 0UL ) );
  static fd_yucacl_fee_t fee;
  memset( &fee, 0, sizeof(fee) );
  uchar pk[ 32 ];
  for( ulong i=0UL; i<32UL; i++ ) pk[ i ] = (uchar)( 0x40+i );
  fd_yucacl_fee_write( &fee, pk, 5UL, fd_log_wallclock()+(long)600e9 );
  ctx->yucacl_fee = &fee;
  t_become_leader( t_slot );
  ctx->crank->prev_config->discriminator = 0x82ccfa1ee0aa0c9bUL;
  fd_bundle_crank_apply( ctx->crank->gen, ctx->crank->prev_config, (fd_acct_addr_t const *)pk, ctx->crank->tip_receiver_owner,
                         ctx->crank->epoch, 5UL );

  /* Two batches of one transaction, of the same fee payer: the first
     goes to execle 0, which stays busy, the second waits on it */
  t_prepare( TILE_CLIENT, 2UL, 1UL, 1UL );
  fd_txn_m_t * m0 = (fd_txn_m_t *)T_FRAG( 0UL );
  fd_txn_m_t * m1 = (fd_txn_m_t *)T_FRAG( 1UL );
  ulong addr_off = fd_txn_m_txn_t( m0 )->acct_addr_off;
  fd_memcpy( fd_txn_m_payload( m1 )+addr_off, fd_txn_m_payload( m0 )+addr_off, FD_TXN_ACCT_ADDR_SZ );
  t_frag( T_IN_RESOLV, T_BH, m0, fd_txn_m_realized_footprint( m0, 1, 0 ) );
  t_frag( T_IN_RESOLV, T_BH, m1, fd_txn_m_realized_footprint( m1, 1, 0 ) );
  for( ulong i=0UL; i<4UL; i++ ) t_credit();
  FD_TEST( t_seqs[ T_OUT_EXECLE ]==1UL && !t_seqs[ T_OUT_EXECLE+1UL ] && pack_tile_yucacl_pending_cnt( ctx )==1UL );
  FD_TEST( ctx->crank->metrics[ 0 ]>=1UL && !ctx->crank->metrics[ 1 ] && !ctx->crank->metrics[ 2 ] );

  ulong up_to_date0 = ctx->crank->metrics[ 0 ];
  long best = LONG_MAX;
  for( ulong r=0UL; r<rounds+2UL; r++ ) {
    long t0 = fd_tickcount();
    for( ulong i=0UL; i<iter_cnt; i++ ) t_credit();
    long dt = fd_tickcount()-t0;
    if( r>=2UL ) best = fd_long_min( best, dt );
  }
  /* nothing changed: the crank was not checked again */
  FD_TEST( ctx->crank->metrics[ 0 ]<=up_to_date0+1UL && !ctx->crank->metrics[ 1 ] );
  FD_TEST( t_seqs[ T_OUT_EXECLE ]==1UL && !t_seqs[ T_OUT_EXECLE+1UL ] && pack_tile_yucacl_pending_cnt( ctx )==1UL );
  FD_LOG_NOTICE(( "%-12s best %.2f ns/iteration", name, (double)best/tick_per_ns/(double)iter_cnt ));
  tile_delete();
}
#endif

/* The harness *********************************************************/

static int
cmp_long( void const * a, void const * b ) {
  long x = *(long const *)a; long y = *(long const *)b;
  return (x>y)-(x<y);
}

static void
report( char const * name,
        char const * phase,
        long *       ins,
        long *       run,
        ulong        rounds,
        ulong        txn_cnt ) {
  qsort( ins, rounds, sizeof(long), cmp_long );
  qsort( run, rounds, sizeof(long), cmp_long );
  double d = tick_per_ns*(double)txn_cnt;
  FD_LOG_NOTICE(( "%-12s insert min %7.1f med %7.1f   %s min %7.1f med %7.1f   ns/txn",
                  name, (double)ins[ 0 ]/d, (double)ins[ rounds/2UL ]/d, phase, (double)run[ 0 ]/d, (double)run[ rounds/2UL ]/d ));
}

static void
bench( fd_pack_t *  pack,
       char const * name,
       int          mode,
       ulong        grp,
       ulong        txn_cnt,
       ulong        rounds ) {
  if( only && strcmp( only, name ) ) return;
  long * ins = malloc( rounds*sizeof(long) );
  long * run = malloc( rounds*sizeof(long) );
  FD_TEST( ins && run );
  ulong id0 = 1UL;
  for( ulong r=0UL; r<2UL; r++, id0+=txn_cnt ) round1( pack, mode, txn_cnt, grp, id0, ins, run ); /* warm up */
  for( ulong r=0UL; r<rounds; r++, id0+=txn_cnt ) round1( pack, mode, txn_cnt, grp, id0, ins+r, run+r );
  report( name, mode==MODE_DELHIT || mode==MODE_DELMISS ? "delete  " : "schedule", ins, run, rounds, txn_cnt );
  free( ins ); free( run );
}

#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
/* bench_be is client1 (or emptyc, mode) with be_cnt Block Engine
   bundles pending, kept (inserted while the builder owns the block) or
   not */

static void
bench_be( fd_pack_t *  pack,
          char const * name,
          int          mode,
          int          kept,
          ulong        be_cnt,
          ulong        txn_cnt,
          ulong        rounds ) {
  if( only && strcmp( only, name ) ) return;
  FD_TEST( txn_cnt+be_cnt<=DEPTH/2UL );
  if( kept ) fd_pack_set_yucacl_owned( pack, 1 );
  uchar meta = 0;
  for( ulong i=0UL; i<be_cnt; i++ ) {
    fd_txn_e_t * _bundle[ 1 ];
    fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, 1UL );
    make_txn( bundle[ 0 ]->txnp, (1UL<<40)+i );
    bundle[ 0 ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BUNDLE;
    ulong deleted;
    FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, 0, &meta, &deleted )>=0 && !deleted );
  }
  fd_pack_set_yucacl_owned( pack, 1 );
  be_pending = be_cnt;
  bench( pack, name, mode, 1UL, txn_cnt, rounds );
  FD_TEST( fd_pack_delete_non_yucacl_bundles( pack )==be_cnt );
  fd_pack_set_yucacl_owned( pack, 0 );
  be_pending = 0UL;
}
#endif

#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
/* ov_batch inserts Yuca batch seq_id, of grp transactions, each of a
   signer of its own (the one account it writes), but the first of
   signer first and the last of signer last, if not 0 */

#define OV_SHARED (1UL<<42)

static void
ov_batch( fd_pack_t * pack,
          uint        seq_id,
          ulong       grp,
          ulong       first,
          ulong       last ) {
  fd_txn_e_t * _bundle[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, grp );
  for( ulong j=0UL; j<grp; j++ ) {
    ulong id = 2000UL+16UL*seq_id+j;
    make_txn( bundle[ j ]->txnp, ( last && j==grp-1UL ) ? last : ( first && !j ) ? first : id );
    fd_memcpy( bundle[ j ]->txnp->payload+1UL+16UL, &id, sizeof(ulong) ); /* its signature its own */
    bundle[ j ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_YUCA;
    bundle[ j ]->yucacl = (fd_txn_yucacl_t){ .seq_id = seq_id, .scheduler_gen = 1, .batch_idx = (uchar)j, .revert_on_error = 1 };
  }
  ulong deleted;
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, grp, 1000UL, 0, NULL, &deleted )>=0 && !deleted );
}

static void
bench_overtake( char const * name,
                ulong        grp,
                int          found,
                ulong        cnt,
                ulong        rounds ) {
  if( only && strcmp( only, name ) ) return;
  ulong  footprint = fd_pack_footprint( DEPTH, 1UL, 2UL, limits );
  void * mem       = aligned_alloc( fd_pack_align(), fd_ulong_align_up( footprint, fd_pack_align() ) );
  FD_TEST( mem );
  fd_pack_t * pack = fd_pack_join( fd_pack_new( mem, DEPTH, 1UL, 2UL, limits, NULL, 0UL, _rng ) );
  FD_TEST( pack );
  fd_pack_set_rotation_end_ns( pack, LONG_MAX );
  fd_pack_set_initializer_bundles_ready( pack );
  int flags = FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_TXN|FD_PACK_SCHEDULE_YUCA_ONLY|FD_PACK_SCHEDULE_YUCA_READY;

  /* In flight: a writer of the account the head writes first.  The
     head writes one more, which each batch behind it writes last. */
  ulong hint;
  ov_batch( pack, 0U, 1UL, 0UL, OV_SHARED );
  FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint ) );
  FD_TEST( fd_pack_schedule_next_microblock_with_bundle_hint( pack, 1500000UL, 0UL, flags, hint, out )==1UL );
  ov_batch( pack, 1U, 2UL, OV_SHARED, OV_SHARED+1UL );
  for( ulong k=0UL; k<FD_PACK_YUCACL_OVERTAKE_BATCH_MAX; k++ ) {
    int free_one = found && k==FD_PACK_YUCACL_OVERTAKE_BATCH_MAX-1UL;
    ov_batch( pack, 2U+(uint)k, grp, 0UL, free_one ? 0UL : OV_SHARED+1UL );
  }
  FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint ) );
  FD_TEST( !fd_pack_schedule_next_microblock_with_bundle_hint( pack, 1500000UL, 1UL, flags, hint, out ) && fd_pack_yucacl_head_conflicts( pack ) );

  long * run = malloc( rounds*sizeof(long) );
  FD_TEST( run );
  for( ulong r=0UL; r<rounds+2UL; r++ ) { /* 2 to warm up */
    long t0 = fd_tickcount();
    for( ulong i=0UL; i<cnt; i++ ) {
      fd_txn_e_t const * cand = fd_pack_yucacl_peek_overtake( pack, &hint );
      FD_TEST( found ? ( cand && cand->yucacl.seq_id==(uint)(1UL+FD_PACK_YUCACL_OVERTAKE_BATCH_MAX) ) : !cand );
    }
    if( r>=2UL ) run[ r-2UL ] = fd_tickcount()-t0;
  }
  qsort( run, rounds, sizeof(long), cmp_long );
  double d = (double)cnt*tick_per_ns;
  FD_LOG_NOTICE(( "%-14s search %8.1f min %8.1f median ns per search", name, (double)run[ 0 ]/d, (double)run[ rounds/2UL ]/d ));
  free( run );
  free( mem );
}
#endif

static void
bench_tile( char const * name,
            int          mode,
            ulong        grp,
            ulong        txn_cnt,
            ulong        rounds ) {
  if( only && strcmp( only, name ) ) return;
  tile_new( mode );
  long * ins = malloc( rounds*sizeof(long) );
  long * run = malloc( rounds*sizeof(long) );
  FD_TEST( ins && run );
  ulong id0 = 1UL;
  for( ulong r=0UL; r<2UL; r++, id0+=txn_cnt ) tile_round( mode, txn_cnt, grp, id0, ins, run ); /* warm up */
  t_mb_cnt = 0UL;
  for( ulong r=0UL; r<rounds; r++, id0+=txn_cnt ) tile_round( mode, txn_cnt, grp, id0, ins+r, run+r );
  report( name, "to done ", ins, run, rounds, txn_cnt );
  FD_LOG_NOTICE(( "%-12s %.2f transactions per microblock", name, (double)(rounds*txn_cnt)/(double)t_mb_cnt ));
  free( ins ); free( run );
  tile_delete();
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) );
  fd_rng_join( fd_rng_new( _rng, 0U, 0UL ) );
  ulong rounds  = fd_env_strip_cmdline_ulong( &argc, &argv, "--rounds", NULL, 50UL   );
  ulong txn_cnt = fd_env_strip_cmdline_ulong( &argc, &argv, "--txn",    NULL, 2000UL );
  only          = fd_env_strip_cmdline_cstr ( &argc, &argv, "--only",   NULL, NULL   );
  FD_TEST( rounds && txn_cnt && !(txn_cnt%FD_PACK_MAX_TXN_PER_BUNDLE) && txn_cnt<=DEPTH/2UL );
  tick_per_ns = fd_tempo_tick_per_ns( NULL );

  ulong footprint = fd_pack_footprint( DEPTH, 1UL, 1UL, limits );
  void * mem = aligned_alloc( fd_pack_align(), fd_ulong_align_up( footprint, fd_pack_align() ) );
  FD_TEST( mem );
  FD_LOG_NOTICE(( "sizeof(fd_txn_e_t) %lu  pack footprint at depth %lu: %lu bytes (%lu per pending transaction)",
                  sizeof(fd_txn_e_t), DEPTH, footprint, footprint/DEPTH ));
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
  if( !only ) footprints();
  if( !only || !strcmp( only, "results" ) ) {
    bench_results( 1UL, 1, rounds );
    bench_results( FD_YUCACL_TXN_MAX, 1, rounds );
    bench_results( 1UL, 0, rounds );
  }
#endif

  fd_pack_t * pack = fd_pack_join( fd_pack_new( mem, DEPTH, 1UL, 1UL, limits, NULL, 0UL, _rng ) );
  FD_TEST( pack );
  fd_pack_set_rotation_end_ns( pack, LONG_MAX ); /* within a leader rotation: no bundle is a pre-rotation one */
  bench( pack, "txn",     MODE_TXN,     1UL,                        txn_cnt, rounds );
  bench( pack, "bundle1", MODE_BUNDLE,  1UL,                        txn_cnt, rounds );
  bench( pack, "bundle5", MODE_BUNDLE,  FD_PACK_MAX_TXN_PER_BUNDLE, txn_cnt, rounds );
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
  bench( pack, "client1", MODE_CLIENT,  1UL,                        txn_cnt, rounds );
  bench( pack, "client5", MODE_CLIENT,  FD_PACK_MAX_TXN_PER_BUNDLE, txn_cnt, rounds );
  bench_be( pack, "client1+stale", MODE_CLIENT, 0, 1024UL, txn_cnt, rounds );
  bench_be( pack, "client1+kept",  MODE_CLIENT, 1, 1024UL, txn_cnt, rounds );
  bench_be( pack, "emptyc+stale",  MODE_EMPTYC, 0, 1024UL, txn_cnt, rounds );
  bench_be( pack, "emptyc+kept",   MODE_EMPTYC, 1, 1024UL, txn_cnt, rounds );
#endif
  bench( pack, "delhit",  MODE_DELHIT,  1UL,                        txn_cnt, rounds );
  bench( pack, "delmiss", MODE_DELMISS, 1UL,                        txn_cnt, rounds );
  bench( pack, "empty",   MODE_EMPTY,   1UL,                        txn_cnt, rounds );
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
  bench( pack, "emptyh",  MODE_EMPTYH,  1UL,                        txn_cnt, rounds );
#endif
  free( mem );
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
  bench_overtake( "overtake1-none", 1UL,                        0, 10000UL, rounds );
  bench_overtake( "overtake1-last", 1UL,                        1, 10000UL, rounds );
  bench_overtake( "overtake5-none", FD_PACK_MAX_TXN_PER_BUNDLE, 0, 10000UL, rounds );
  bench_overtake( "overtake5-last", FD_PACK_MAX_TXN_PER_BUNDLE, 1, 10000UL, rounds );
#endif

  t_frags = aligned_alloc( FD_CHUNK_ALIGN, fd_ulong_align_up( sizeof(fd_became_leader_t), FD_CHUNK_ALIGN ) + txn_cnt*T_STRIDE );
  FD_TEST( t_frags );
  bench_idle( "idle",         TILE_STOCK,  100000UL,                            rounds );
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
  bench_idle( "idle+yucacl",  TILE_YUCACL, 100000UL,                            rounds );
  bench_blocked( "client-blocked", 100000UL, rounds );
#endif
  bench_tile( "tile",         TILE_STOCK,  1UL,                        txn_cnt, rounds );
#ifdef FD_PACK_SCHEDULE_YUCA_ONLY
  bench_tile( "tile+yucacl",  TILE_YUCACL, 1UL,                        txn_cnt, rounds );
  bench_tile( "tile-client1", TILE_CLIENT, 1UL,                        txn_cnt, rounds );
  bench_tile( "tile-client5", TILE_CLIENT, FD_PACK_MAX_TXN_PER_BUNDLE, txn_cnt, rounds );
#endif
  free( t_frags );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
