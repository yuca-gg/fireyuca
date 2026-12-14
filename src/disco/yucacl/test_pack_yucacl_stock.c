/* test_pack_yucacl_stock: pack without the client mode is upstream's.

   Two seeded streams are digested.  One goes through fd_pack's upstream
   API (transactions, votes, Block Engine bundles and initializers,
   schedules on every execle with every flag combination, completions,
   initializer results, block ends, expiry, deletion by signature, a
   signature twice): every return value, every scheduled transaction and
   its flags, the pending counts.  The other goes through the pack tile
   without the yucacl tile (fd_pack_tile.c's callbacks: resolv frags of
   transactions, votes and Block Engine bundles, leader slots that start,
   end on time or switch, execle completions and rebates): every
   microblock and trailer pack publishes, every frag to poh.  The
   expected digests were taken from this very file built against
   upstream v26.11.4, with clang 21, with AVX-512, AVX2 and neither
   (MACHINE native on Zen 4, linux_clang_haswell, linux_clang_sse), all
   alike, so a change that alters the stock path fails here, whatever
   the machine.  The streams stay clear of the two
   stock paths that intentionally differ: more than BUNDLE_N bundles
   without pending bundles going empty, and the compressed slot counter
   wrapping.

   To take the digests again after a rebase: copy this file into an
   upstream checkout, build it there as a unit test linked like this one
   and run it with --print. */

#include "../pack/fd_pack_tile.c"
#include "../fd_txn_m.h"
#include <math.h>
#include <stdlib.h>
#include <string.h>

#if FD_USING_GCC && __GNUC__ >= 15
#pragma GCC diagnostic ignored "-Wunterminated-string-initialization"
#endif

FD_IMPORT_BINARY( sample_vote, "src/disco/pack/sample_vote.bin" );

static char const WORK_PROGRAM_ID[ FD_TXN_ACCT_ADDR_SZ ] = "Work Program Id Consumes 1<<j CU";

#define DEPTH (512UL)
#define BANKS (4UL)
#define ACCTS (24U)

static fd_txn_e_t out[ MAX_TXN_PER_MICROBLOCK+FD_PACK_MAX_TXN_PER_BUNDLE ];

/* make_txn: a legacy transaction of signer id writing the accounts in
   writes and reading those in reads (one per character), compute CUs
   at a fee growing with priority */

static void
make_txn( fd_txn_p_t * txnp,
          ulong        id,
          uint         compute,
          double       priority,
          char const * writes,
          char const * reads ) {
  uchar *    p      = txnp->payload;
  uchar *    p_base = p;
  fd_txn_t * t      = TXN( txnp );

  *(p++) = (uchar)1;
  memset( p, 'g', FD_TXN_SIGNATURE_SZ );
  fd_memcpy( p, &id, sizeof(ulong) );
  p += FD_TXN_SIGNATURE_SZ;
  t->transaction_version   = FD_TXN_VLEGACY;
  t->signature_cnt         = 1;
  t->signature_off         = 1;
  t->message_off           = FD_TXN_SIGNATURE_SZ+1UL;
  t->readonly_signed_cnt   = 0;
  t->readonly_unsigned_cnt = (uchar)(strlen( reads )+2UL);
  t->acct_addr_cnt         = (ushort)(1UL+strlen( reads )+2UL+strlen( writes ));
  t->acct_addr_off         = FD_TXN_SIGNATURE_SZ+1UL;

  *p = 's'+0x80; fd_memcpy( p+1, &id, sizeof(ulong) ); memset( p+9, 'S', FD_TXN_ACCT_ADDR_SZ-9 ); p += FD_TXN_ACCT_ADDR_SZ;
  for( ulong j=0UL; writes[ j ]; j++ ) { memset( p, writes[ j ], FD_TXN_ACCT_ADDR_SZ ); p += FD_TXN_ACCT_ADDR_SZ; }
  fd_memcpy( p, FD_COMPUTE_BUDGET_PROGRAM_ID, FD_TXN_ACCT_ADDR_SZ ); p += FD_TXN_ACCT_ADDR_SZ;
  fd_memcpy( p, WORK_PROGRAM_ID,              FD_TXN_ACCT_ADDR_SZ ); p += FD_TXN_ACCT_ADDR_SZ;
  for( ulong j=0UL; reads[ j ]; j++ )  { memset( p, reads[ j ],  FD_TXN_ACCT_ADDR_SZ ); p += FD_TXN_ACCT_ADDR_SZ; }

  t->recent_blockhash_off         = 0;
  t->addr_table_lookup_cnt        = 0;
  t->addr_table_adtl_writable_cnt = 0;
  t->addr_table_adtl_cnt          = 0;
  t->instr_cnt                    = (ushort)(2UL+(ulong)fd_uint_popcnt( compute ));

  uchar prog_start = (uchar)(1UL+strlen( writes ));
  t->instr[ 0 ] = (fd_txn_instr_t){ .program_id = prog_start, .data_sz = 5, .acct_off = (ushort)(p-p_base), .data_off = (ushort)(p-p_base) };
  *p = 2; fd_memcpy( p+1, &compute, sizeof(uint) ); p += 5UL; /* SetComputeUnitLimit */

  ulong rewards_per_cu = (ulong)( pow( 5.0, priority )*10000.0/(double)compute );
  t->instr[ 1 ] = (fd_txn_instr_t){ .program_id = prog_start, .data_sz = 9, .acct_off = (ushort)(p-p_base), .data_off = (ushort)(p-p_base) };
  *p = 3; fd_memcpy( p+1, &rewards_per_cu, sizeof(ulong) ); p += 9UL; /* SetComputeUnitPrice */

  ulong k = 2UL;
  for( uint j=0U; j<32U; j++ ) {
    if( !(compute & (1U<<j)) ) continue;
    *p = (uchar)j;
    t->instr[ k++ ] = (fd_txn_instr_t){ .program_id = (uchar)(prog_start+1), .data_sz = 1, .acct_off = (ushort)(p-p_base), .data_off = (ushort)(p-p_base) };
    p++;
  }
  txnp->payload_sz = (ushort)(p-p_base);
  txnp->flags      = 0U;
  txnp->source_tpu = FD_TXN_M_TPU_SOURCE_QUIC;
}

static void
make_vote( fd_txn_p_t * txnp,
           ulong        i ) {
  uchar * p = txnp->payload;
  fd_memcpy( p, sample_vote, sample_vote_sz );
  txnp->payload_sz = (ushort)sample_vote_sz;
  p[ 0x01+(i%8) ] = (uchar)(p[ 0x01+(i%8) ]+1UL+(i/8));
  p[ 0x45+(i%8) ] = (uchar)(p[ 0x45+(i%8) ]+1UL+(i/8));
  p[ 0x65+(i%8) ] = (uchar)(p[ 0x65+(i%8) ]+1UL+(i/8));
  FD_TEST( fd_txn_parse( p, sample_vote_sz, TXN( txnp ), NULL ) );
  txnp->flags      = 0U;
  txnp->source_tpu = FD_TXN_M_TPU_SOURCE_GOSSIP;
}

static uchar metrics_scratch[ FD_METRICS_FOOTPRINT( 0 ) ] __attribute__((aligned(FD_METRICS_ALIGN)));

/* rng_after_new moves pack's rng, after fd_pack_new, to a point that
   does not depend on the machine: fd_pack_new hands the same rng to its
   duplicate account check, which draws 64 bytes of it with AVX-512, 32
   with AVX and none without (fd_chkdup_new).  Pack keeps drawing from it
   to pick what to evict when full (delete_worst) and a penalty treap,
   so without this the same stream evicts differently, all as valid, on
   different machines, upstream included. */

static void
rng_after_new( fd_rng_t * rng ) {
  fd_rng_idx_set( rng, 1UL<<32 );
}

static ulong digest;
static ulong stat_sched[ 4 ]; /* transactions, bundle members, initializers, votes */

static void mix( ulong x ) { digest = fd_ulong_hash( digest ^ x ) + 0x9e3779b97f4a7c15UL; }

static void
random_accts( fd_rng_t * rng,
              char *     s,
              ulong      max ) {
  ulong n = fd_rng_uint_roll( rng, (uint)max+1U );
  for( ulong i=0UL; i<n; i++ ) s[ i ] = (char)( 'A'+fd_rng_uint_roll( rng, ACCTS ) );
  s[ n ] = '\0';
}

static ulong
run( uint  seed,
     ulong step_cnt ) {
  fd_rng_t _rng[1];
  fd_rng_t * rng = fd_rng_join( fd_rng_new( _rng, seed, 0UL ) );
  fd_rng_t _prng[1];
  fd_rng_t * prng = fd_rng_join( fd_rng_new( _prng, seed^0x5eedU, 0UL ) );

  fd_pack_limits_t limits[1] = {{
    .max_cost_per_block           = 4000000UL,
    .max_write_cost_per_acct      = 1200000UL,
    .max_data_bytes_per_block     = 1UL<<19,
    .max_txn_per_microblock       = 8UL,
    .max_microblocks_per_block    = 400UL,
    .max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK,
  }};
  ulong footprint = fd_pack_footprint( DEPTH, 40UL, BANKS, limits );
  void * mem = aligned_alloc( fd_pack_align(), fd_ulong_align_up( footprint, fd_pack_align() ) );
  FD_TEST( mem );
  memset( mem, 0, footprint );
  fd_pack_t * pack = fd_pack_join( fd_pack_new( mem, DEPTH, 40UL, BANKS, limits, NULL, 0UL, prng ) );
  FD_TEST( pack );
  rng_after_new( prng );

  digest = seed;
  ulong next_id     = 1UL;
  ulong vote_id     = 0UL;
  ulong height      = 1000UL;
  ulong busy        = 0UL;
  uchar meta[ 40 ]  = {0};

  for( ulong step=0UL; step<step_cnt; step++ ) {
    uint r = fd_rng_uint_roll( rng, 1000U );
    char w[ 8 ], rd[ 8 ];
    ulong deleted = 0UL;
    if( r<300U ) {
      /* A transaction, sometimes one already seen */
      fd_txn_e_t * spot = fd_pack_insert_txn_init( pack );
      random_accts( rng, w, 3UL ); random_accts( rng, rd, 3UL );
      ulong id = ( next_id>8UL && !fd_rng_uint_roll( rng, 16U ) ) ? next_id-1UL-fd_rng_uint_roll( rng, 8U ) : next_id++;
      uint cus = 1000U*(1U+fd_rng_uint_roll( rng, 400U )); /* one roll per statement: argument order is unspecified */
      make_txn( spot->txnp, id, cus, (double)fd_rng_uint_roll( rng, 12U ), w, rd );
      if( !fd_rng_uint_roll( rng, 32U ) ) { fd_pack_insert_txn_cancel( pack, spot ); mix( 1UL ); continue; }
      int rc = fd_pack_insert_txn_fini( pack, spot, height+fd_rng_uint_roll( rng, 300U ), &deleted );
      mix( (ulong)(long)rc ); mix( deleted );
    } else if( r<380U ) {
      fd_txn_e_t * spot = fd_pack_insert_txn_init( pack );
      make_vote( spot->txnp, (vote_id++)%1800UL );
      int rc = fd_pack_insert_txn_fini( pack, spot, height+200UL, &deleted );
      mix( (ulong)(long)rc ); mix( deleted );
    } else if( r<450U ) {
      /* A Block Engine bundle, now and then an initializer */
      int   ib  = !fd_rng_uint_roll( rng, 8U );
      ulong cnt = ib ? 1UL : 1UL+fd_rng_uint_roll( rng, FD_PACK_MAX_TXN_PER_BUNDLE );
      fd_txn_e_t * _bundle[ FD_PACK_MAX_TXN_PER_BUNDLE ];
      fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, cnt );
      for( ulong j=0UL; j<cnt; j++ ) {
        random_accts( rng, w, 2UL ); random_accts( rng, rd, 2UL );
        uint cus = 1000U*(1U+fd_rng_uint_roll( rng, 300U ));
        make_txn( bundle[ j ]->txnp, next_id++, cus, (double)fd_rng_uint_roll( rng, 12U ), w, rd );
        bundle[ j ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BUNDLE;
      }
      meta[ 0 ] = (uchar)fd_rng_uint_roll( rng, 256U );
      if( !fd_rng_uint_roll( rng, 32U ) ) { fd_pack_insert_bundle_cancel( pack, bundle, cnt ); mix( 2UL ); continue; }
      int rc = fd_pack_insert_bundle_fini( pack, bundle, cnt, height+fd_rng_uint_roll( rng, 300U ), ib, ib ? NULL : meta, &deleted );
      mix( (ulong)(long)rc ); mix( deleted );
    } else if( r<750U ) {
      ulong bank = fd_rng_uint_roll( rng, BANKS );
      if( busy & (1UL<<bank) ) { fd_pack_microblock_complete( pack, bank ); busy &= ~(1UL<<bank); mix( 3UL ); }
      int flags = (int)( (1U+fd_rng_uint_roll( rng, 3U ))<<1 ); /* BUNDLE, TXN or both */
      ulong cnt = fd_pack_schedule_next_microblock( pack, 1500000UL, bank, flags, out );
      mix( cnt );
      for( ulong j=0UL; j<cnt; j++ ) {
        mix( fd_ulong_load_8( out[ j ].txnp->payload+1UL ) );
        mix( out[ j ].txnp->flags );
        mix( out[ j ].txnp->pack_cu.requested_exec_plus_acct_data_cus );
        stat_sched[ 0 ]++;
        stat_sched[ 1 ] += !!(out[ j ].txnp->flags & FD_TXN_P_FLAGS_BUNDLE);
        stat_sched[ 2 ] += !!(out[ j ].txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE);
        stat_sched[ 3 ] += out[ j ].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_GOSSIP;
      }
      if( cnt ) busy |= 1UL<<bank;
    } else if( r<850U ) {
      ulong bank = fd_rng_uint_roll( rng, BANKS );
      mix( (ulong)fd_pack_microblock_complete( pack, bank ) );
      busy &= ~(1UL<<bank);
    } else if( r<870U ) {
      /* The initializer's result */
      fd_pack_rebate_t rebate[1];
      memset( rebate, 0, sizeof(rebate) );
      rebate->ib_result = (int)fd_rng_uint_roll( rng, 3U )-1;
      fd_pack_rebate_cus( pack, rebate );
    } else if( r<880U ) {
      fd_pack_set_initializer_bundles_ready( pack );
    } else if( r<900U ) {
      for( ulong b=0UL; b<BANKS; b++ ) fd_pack_microblock_complete( pack, b );
      busy = 0UL;
      fd_pack_end_block( pack );
      height += 1UL;
      mix( 4UL );
    } else if( r<920U ) {
      mix( fd_pack_expire_before( pack, height-150UL+fd_rng_uint_roll( rng, 200U ) ) );
    } else if( r<960U ) {
      /* Delete by signature: one seen, or not */
      fd_ed25519_sig_t sig;
      fd_txn_p_t txnp[1];
      make_txn( txnp, next_id>1UL ? 1UL+fd_rng_uint_roll( rng, (uint)next_id ) : 1UL, 1000U, 1.0, "", "" );
      fd_memcpy( sig, txnp->payload+1UL, 64UL );
      mix( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)&sig ) );
    } else {
      void const * m = fd_pack_peek_bundle_meta( pack );
      mix( m ? (ulong)((uchar const *)m)[ 0 ]+1UL : 0UL );
    }
    mix( fd_pack_avail_txn_cnt( pack ) );
    mix( fd_pack_current_block_cost( pack ) );
  }
  void * scratch = aligned_alloc( fd_pack_align(), fd_ulong_align_up( footprint, fd_pack_align() ) );
  FD_TEST( scratch && !fd_pack_verify( pack, scratch ) );
  free( scratch );

  fd_pack_delete( fd_pack_leave( pack ) );
  free( mem );
  fd_rng_delete( fd_rng_leave( prng ) );
  fd_rng_delete( fd_rng_leave( rng ) );
  return digest;
}


/* The pack tile stream: fd_pack_tile.c's callbacks on a heap pack with
   T_EXECLE execle tiles, its links heap mcaches and dcaches, as stem
   calls them (before_credit, after_credit, then a frag's during_frag
   and after_frag). */

#define T_EXECLE    (3UL)
#define T_OUT_POH   (T_EXECLE)
#define T_OUT_CNT   (T_EXECLE+1UL)
#define T_LINK      (128UL)
#define T_IN_RESOLV (0UL)
#define T_IN_REPLAY (1UL)
#define T_IN_EXECLE (2UL)

static fd_frag_meta_t *  t_mc   [ T_OUT_CNT ];
static uchar *           t_dc   [ T_OUT_CNT ];
static ulong             t_seq  [ T_OUT_CNT ];
static ulong             t_depth[ T_OUT_CNT ];
static ulong             t_cr   [ T_OUT_CNT ];
static ulong             t_rx   [ T_OUT_CNT ];
static int               t_rel  [ T_OUT_CNT ];
static ulong             t_min_cr;
static fd_stem_context_t t_stem[1];
static ulong             t_cur[ T_EXECLE ];
static uchar             t_in[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
static fd_pack_ctx_t *   t_ctx;

static fd_pack_out_ctx_t
t_link( ulong idx,
        ulong mtu ) {
  void * mc_mem = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( T_LINK, 0UL ) );
  t_mc[ idx ] = fd_mcache_join( fd_mcache_new( mc_mem, T_LINK, 0UL, 0UL ) );
  ulong data_sz = fd_dcache_req_data_sz( mtu, T_LINK, 1UL, 1 );
  t_dc[ idx ] = aligned_alloc( fd_dcache_align(), fd_ulong_align_up( fd_dcache_footprint( data_sz, 0UL ), fd_dcache_align() ) );
  uchar * dcache = fd_dcache_join( fd_dcache_new( t_dc[ idx ], data_sz, 0UL ) );
  FD_TEST( t_mc[ idx ] && dcache );
  t_seq[ idx ] = 0UL; t_depth[ idx ] = T_LINK; t_cr[ idx ] = ULONG_MAX; t_rx[ idx ] = 0UL; t_rel[ idx ] = 0;
  ulong chunk0 = fd_dcache_compact_chunk0( t_dc[ idx ], dcache );
  return (fd_pack_out_ctx_t){ .mem = (fd_wksp_t *)t_dc[ idx ], .chunk0 = chunk0, .chunk = chunk0,
                              .wmark = fd_dcache_compact_wmark( t_dc[ idx ], dcache, mtu ), .out_idx = idx };
}

static void
t_free( void ) {
  for( ulong i=0UL; i<T_OUT_CNT; i++ ) {
    free( fd_mcache_delete( fd_mcache_leave( t_mc[ i ] ) ) );
    free( t_dc[ i ] );
  }
  void * pack_mem = fd_pack_delete( fd_pack_leave( t_ctx->pack ) );
  free( pack_mem );
  free( t_ctx );
}

static void
t_new( fd_rng_t * prng ) {
  fd_pack_limits_t limits[1] = {{
    .max_cost_per_block           = 48000000UL,
    .max_write_cost_per_acct      = 12000000UL,
    .max_data_bytes_per_block     = 5UL<<20,
    .max_txn_per_microblock       = EFFECTIVE_TXN_PER_MICROBLOCK,
    .max_microblocks_per_block    = 1UL<<20,
    .max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK,
  }};
  ulong footprint = fd_pack_footprint( DEPTH, BUNDLE_META_SZ, T_EXECLE, limits );
  void * pack_mem = aligned_alloc( fd_pack_align(), fd_ulong_align_up( footprint, fd_pack_align() ) );
  FD_TEST( pack_mem );
  memset( pack_mem, 0, footprint );

  t_ctx = aligned_alloc( alignof(fd_pack_ctx_t), fd_ulong_align_up( sizeof(fd_pack_ctx_t), alignof(fd_pack_ctx_t) ) );
  FD_TEST( t_ctx );
  memset( t_ctx, 0, sizeof(fd_pack_ctx_t) );
  fd_pack_ctx_t * ctx = t_ctx;
  ctx->pack = fd_pack_join( fd_pack_new( pack_mem, DEPTH, BUNDLE_META_SZ, T_EXECLE, limits, NULL, 0UL, prng ) );
  FD_TEST( ctx->pack );
  rng_after_new( prng );
  ctx->rng                      = prng;
  ctx->strategy                 = FD_PACK_STRATEGY_PERF; /* BALANCED paces on the wallclock */
  ctx->max_pending_transactions = DEPTH;
  ctx->leader_slot              = ULONG_MAX;
  ctx->max_shreds_per_block     = ULONG_MAX;
  ctx->execle_cnt               = T_EXECLE;
  ctx->execle_idle_bitset       = fd_ulong_mask_lsb( (int)T_EXECLE );
  ctx->use_consumed_cus         = 1;
  ctx->metric_state_begin       = fd_tickcount();
  fd_clock_tile_init( ctx->clock );
  for( ulong i=0UL; i<T_EXECLE; i++ ) {
    t_cur[ i ]               = ULONG_MAX;
    ctx->execle_current[ i ] = &t_cur[ i ];
    ctx->execle_expect[ i ]  = ULONG_MAX;
    ctx->execle_out[ i ]     = t_link( i, MAX_MICROBLOCK_SZ );
  }
  ctx->poh_out = t_link( T_OUT_POH, sizeof(fd_done_packing_t) );
  fd_histf_join( fd_histf_new( ctx->schedule_duration, 1UL, 2UL ) );
  fd_histf_join( fd_histf_new( ctx->no_sched_duration, 1UL, 2UL ) );
  fd_histf_join( fd_histf_new( ctx->insert_duration,   1UL, 2UL ) );
  fd_histf_join( fd_histf_new( ctx->complete_duration, 1UL, 2UL ) );
  ctx->in_kind[ T_IN_RESOLV ] = IN_KIND_RESOLV;
  ctx->in_kind[ T_IN_REPLAY ] = IN_KIND_REPLAY;
  ctx->in_kind[ T_IN_EXECLE ] = IN_KIND_EXECLE;
#ifdef PACK_TILE_YUCACL_CTX
  ctx->yucacl_out.out_idx = ULONG_MAX; /* without the yucacl tile, as pack_tile_yucacl_init leaves it */
  pack_tile_yucacl_metrics_init( ctx );
#endif
  t_min_cr = ULONG_MAX;
  *t_stem = (fd_stem_context_t){ .mcaches = t_mc, .seqs = t_seq, .depths = t_depth, .cr_avail = t_cr,
                                 .min_cr_avail = &t_min_cr, .out_reliable = t_rel };
}

/* t_drain digests what pack published since the last call */

static void
t_drain( void ) {
  for( ulong i=0UL; i<T_OUT_CNT; i++ ) {
    while( t_rx[ i ]!=t_seq[ i ] ) {
      fd_frag_meta_t const * meta = t_mc[ i ] + fd_mcache_line_idx( t_rx[ i ], T_LINK );
      FD_TEST( meta->seq==t_rx[ i ] );
      t_rx[ i ]++;
      /* Sizes are not digested: fd_txn_e_t is larger with the yucacl
         tile's batch metadata */
      mix( i ); mix( meta->sig ); mix( !!meta->sz );
      if( i==T_OUT_POH ) continue;
      fd_txn_e_t const * mb = fd_chunk_to_laddr_const( t_dc[ i ], meta->chunk );
      ulong cnt = (meta->sz-sizeof(fd_microblock_execle_trailer_t))/sizeof(fd_txn_e_t);
      mix( cnt );
      for( ulong j=0UL; j<cnt; j++ ) {
        mix( fd_ulong_load_8( mb[ j ].txnp->payload+1UL ) );
        mix( mb[ j ].txnp->flags );
        mix( mb[ j ].txnp->source_tpu );
        stat_sched[ 0 ]++;
        stat_sched[ 1 ] += !!(mb[ j ].txnp->flags & FD_TXN_P_FLAGS_BUNDLE);
        stat_sched[ 3 ] += mb[ j ].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_GOSSIP;
      }
      fd_microblock_execle_trailer_t const * trailer = (fd_microblock_execle_trailer_t const *)(mb+cnt);
      mix( trailer->microblock_idx ); mix( trailer->pack_idx ); mix( trailer->pack_txn_idx ); mix( (ulong)trailer->is_bundle );
    }
  }
}

static void
t_frag( ulong        in_idx,
        ulong        sig,
        void const * data,
        ulong        sz ) {
  if( data!=t_in ) fd_memcpy( t_in, data, sz );
  t_ctx->in[ in_idx ] = (fd_pack_in_ctx_t){ .mem = (fd_wksp_t *)t_in, .chunk0 = 0UL, .wmark = 1UL<<20 };
  during_frag( t_ctx, in_idx, 0UL, sig, 0UL, sz, 0UL );
  after_frag( t_ctx, in_idx, 0UL, sig, sz, 0UL, 0UL, t_stem );
  t_drain();
}

static void
t_credit( void ) {
  int charge_busy = 0;
  int poll_in     = 1;
  t_ctx->skip_cnt = 0L;
  before_credit( t_ctx, t_stem, &charge_busy );
  after_credit( t_ctx, t_stem, &poll_in, &charge_busy );
  t_drain();
}

static void
t_send( fd_txn_p_t const * txnp,
        uchar              source_tpu,
        ulong              bundle_id,
        ulong              bundle_txn_cnt,
        uchar              commission,
        ulong              block_height ) {
  fd_txn_m_t * m = (fd_txn_m_t *)t_in;
  memset( m, 0, sizeof(fd_txn_m_t) );
  m->payload_sz = txnp->payload_sz;
  m->source_tpu = source_tpu;
  m->block_engine.bundle_id      = bundle_id;
  m->block_engine.bundle_txn_cnt = bundle_txn_cnt;
  m->block_engine.commission     = commission;
  memset( m->block_engine.commission_pubkey, commission, 32UL );
  fd_memcpy( fd_txn_m_payload( m ), txnp->payload, txnp->payload_sz );
  fd_txn_t const * t = TXN( txnp );
  m->txn_t_sz = (ushort)fd_txn_footprint( t->instr_cnt, t->addr_table_lookup_cnt );
  fd_memcpy( fd_txn_m_txn_t( m ), t, m->txn_t_sz );
  t_frag( T_IN_RESOLV, block_height, m, fd_txn_m_realized_footprint( m, 1, 0 ) );
}

static ulong
run_tile( uint  seed,
          ulong step_cnt ) {
  fd_rng_t _rng[1];
  fd_rng_t * rng = fd_rng_join( fd_rng_new( _rng, seed, 0UL ) );
  fd_rng_t _prng[1];
  fd_rng_t * prng = fd_rng_join( fd_rng_new( _prng, seed^0x7117U, 0UL ) );
  t_new( prng );

  digest = seed;
  ulong next_id   = 1UL;
  ulong vote_id   = 0UL;
  ulong bundle_id = 1000UL;
  ulong slot      = 100UL;
  ulong height    = 5000UL;

  for( ulong step=0UL; step<step_cnt; step++ ) {
    uint r = fd_rng_uint_roll( rng, 1000U );
    char w[ 8 ], rd[ 8 ];
    fd_txn_p_t txnp[1];
    if( r<300U ) {
      random_accts( rng, w, 3UL ); random_accts( rng, rd, 2UL );
      uint cus = 1000U*(1U+fd_rng_uint_roll( rng, 300U ));
      make_txn( txnp, next_id++, cus, (double)fd_rng_uint_roll( rng, 12U ), w, rd );
      t_send( txnp, FD_TXN_M_TPU_SOURCE_QUIC, 0UL, 0UL, 0, height-fd_rng_uint_roll( rng, 200U ) );
    } else if( r<360U ) {
      make_vote( txnp, (vote_id++)%1800UL );
      t_send( txnp, FD_TXN_M_TPU_SOURCE_GOSSIP, 0UL, 0UL, 0, height );
    } else if( r<420U ) {
      /* A Block Engine bundle, sometimes with a member lost */
      ulong cnt  = 1UL+fd_rng_uint_roll( rng, FD_PACK_MAX_TXN_PER_BUNDLE );
      ulong sent = fd_rng_uint_roll( rng, 16U ) ? cnt : fd_rng_uint_roll( rng, (uint)cnt );
      uchar commission = (uchar)( 1U+fd_rng_uint_roll( rng, 8U ) );
      bundle_id++;
      for( ulong j=0UL; j<sent; j++ ) {
        random_accts( rng, w, 2UL );
        uint cus = 1000U*(1U+fd_rng_uint_roll( rng, 200U ));
        make_txn( txnp, next_id++, cus, (double)fd_rng_uint_roll( rng, 12U ), w, "" );
        t_send( txnp, FD_TXN_M_TPU_SOURCE_BUNDLE, bundle_id, j ? 0UL : cnt, commission, height );
      }
    } else if( r<740U ) {
      ulong e = fd_rng_uint_roll( rng, (uint)T_EXECLE+1U );
      if( e<T_EXECLE ) t_cur[ e ] = t_ctx->execle_expect[ e ];
      t_credit();
    } else if( r<770U ) {
      /* A rebate for the slot, sometimes an initializer's result */
      fd_pack_rebate_t rebate[1];
      memset( rebate, 0, sizeof(rebate) );
      rebate->ib_result = (int)fd_rng_uint_roll( rng, 3U )-1;
      t_frag( T_IN_EXECLE, t_ctx->leader_slot==ULONG_MAX ? slot : t_ctx->leader_slot, rebate, FD_PACK_REBATE_MIN_SZ );
    } else if( r<790U ) {
      /* The next leader slot, a switch if one is being packed */
      fd_became_leader_t bl;
      memset( &bl, 0, sizeof(bl) );
      long now = fd_log_wallclock();
      bl.slot                                     = slot;
      bl.slot_start_ns                            = now;
      bl.slot_end_ns                              = now+(long)60e9;
      bl.block_height                             = height;
      bl.max_microblocks_in_slot                  = 64UL+fd_rng_uint_roll( rng, 512U );
      bl.ticks_per_slot                           = 64UL;
      bl.tick_duration_ns                         = 6250000UL;
      bl.hashcnt_per_tick                         = 2UL;
      bl.limits.slot_max_cost                     = FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND+1000000UL*fd_rng_uint_roll( rng, 20U );
      bl.limits.slot_max_write_cost_per_acct      = 12000000UL;
      bl.limits.slot_max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK;
      bl.limits.slot_max_data_shreds              = 32768UL;
      t_frag( T_IN_REPLAY, REPLAY_SIG_BECAME_LEADER, &bl, sizeof(bl) );
      /* No crank here: the tips as if already set, so bundles go */
      if( fd_rng_uint_roll( rng, 4U ) ) fd_pack_set_initializer_bundles_ready( t_ctx->pack );
      mix( t_ctx->leader_slot );
      slot++; height++;
    } else if( r<800U ) {
      /* The slot ends on time */
      if( t_ctx->leader_slot!=ULONG_MAX ) { t_ctx->slot_end_ns = 0L; t_credit(); mix( t_ctx->leader_slot ); }
    } else {
      t_credit();
    }
    mix( fd_pack_avail_txn_cnt( t_ctx->pack ) );
  }

  t_free();
  fd_rng_delete( fd_rng_leave( prng ) );
  fd_rng_delete( fd_rng_leave( rng ) );
  return digest;
}

/* expected and expected_tile from upstream v26.11.4 */

static ulong const expected_tile[] = {
  0x5a313738963908a4UL, 0xa7be28cad83a99b2UL, 0x92730db618344b6bUL, 0xcdd52fcf37ce92b0UL
};

static ulong const expected[] = {
  0x83cd82d00f4371e8UL, 0xc0e8c9632b0c01a5UL, 0x25328119ef0c455bUL, 0x6fa0fc6c40f01280UL,
  0x6dd2013e0cf331ffUL, 0xe2eb1ab21ae4f787UL, 0x4e413a103ffbef33UL, 0x5cf2563d49bbe5e7UL
};

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) );
  int   print    = fd_env_strip_cmdline_contains( &argc, &argv, "--print" );
  ulong step_cnt = 40000UL;
  ulong run_cnt  = sizeof(expected)/sizeof(expected[0]);
  for( ulong i=0UL; i<run_cnt; i++ ) {
    ulong d = run( (uint)(i+1UL), step_cnt );
    if( print ) FD_LOG_NOTICE(( "seed %lu: 0x%016lxUL (scheduled %lu, bundle members %lu, initializers %lu, votes %lu)",
                                i+1UL, d, stat_sched[ 0 ], stat_sched[ 1 ], stat_sched[ 2 ], stat_sched[ 3 ] ));
    else if( FD_UNLIKELY( d!=expected[ i ] ) ) FD_LOG_ERR(( "seed %lu: digest 0x%016lx, upstream 0x%016lx", i+1UL, d, expected[ i ] ));
  }
  ulong tile_cnt = sizeof(expected_tile)/sizeof(expected_tile[0]);
  for( ulong i=0UL; i<tile_cnt; i++ ) {
    memset( stat_sched, 0, sizeof(stat_sched) );
    ulong d = run_tile( (uint)(i+1UL), 10000UL );
    if( print ) FD_LOG_NOTICE(( "tile seed %lu: 0x%016lxUL (scheduled %lu, bundle members %lu, votes %lu)",
                                i+1UL, d, stat_sched[ 0 ], stat_sched[ 1 ], stat_sched[ 3 ] ));
    else if( FD_UNLIKELY( d!=expected_tile[ i ] ) ) FD_LOG_ERR(( "tile seed %lu: digest 0x%016lx, upstream 0x%016lx", i+1UL, d, expected_tile[ i ] ));
  }
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
