/* test_pack_tile_yucacl: the pack side of the Yuca client mode.

   - The leader state pack publishes on pack_yucacl (fd_pack_tile_yucacl.c)
     for the yucacl tile: the snapshot
     (slot, tick 0, CU left, slot end, parent) and the cadence
     (at once on a new slot, otherwise at most every 5 ms and only when
     it changed), with the block cost read from the test.
   - fd_pack's client mode (fd_pack_yucacl.h): the builder's batches go
     out in the order they came, an atomic one whole in one
     microblock, a busy head blocking the batches behind it but one
     that shares no account with those before it
     (fd_pack_yucacl_peek_overtake); Yuca-only
     scheduling takes only batches; a batch needs the caller's
     YUCA_READY and a live hint; no capacity failure defers a batch;
     bundle ordinals are reclaimed when pending bundles never go
     empty.
   - The pack tile in client mode: fd_pack_tile.c's callbacks on a heap
     pack with two execle tiles (three in a case of test_tile_overtake),
     its links heap mcaches and dcaches.
     The crank in client mode (a signer stub), no room to track a batch,
     a batch that does not fit the block, and a seeded property test (--seed, --seeds, --steps) over a stream
     of batches, local traffic, motor's reports, hand-backs and slot
     changes. */

#define fd_pack_current_block_cost test_block_cost
#define fd_keyguard_client_sign    test_keyguard_sign
#define PACK_YUCACL_RECLAIM_NS     ((long)1e15) /* never on the test's clock: t_reclaim_due */
#include "../pack/fd_pack_tile.c"
#undef fd_keyguard_client_sign
#undef fd_pack_current_block_cost

#include <math.h>
#include <stdlib.h>

ulong fd_pack_current_block_cost( fd_pack_t const * pack );

static ulong test_cost = ULONG_MAX; /* ULONG_MAX: the pack's own */

ulong
test_block_cost( fd_pack_t const * pack ) {
  return test_cost==ULONG_MAX ? fd_pack_current_block_cost( pack ) : test_cost;
}

/* The crank's signer: a signature that differs per message */

static ulong test_sign_cnt;

void
test_keyguard_sign( fd_keyguard_client_t * client,
                    uchar *                signature,
                    uchar const *          sign_data,
                    ulong                  sign_data_len,
                    int                    sign_type ) {
  (void)client; (void)sign_type;
  memset( signature, 0x5a, 64UL );
  ulong h = fd_hash( ++test_sign_cnt, sign_data, sign_data_len );
  fd_memcpy( signature, &h, sizeof(ulong) );
}

static uchar metrics_scratch[ FD_METRICS_FOOTPRINT( 0 ) ] __attribute__((aligned(FD_METRICS_ALIGN)));

#define LS_DEPTH (128UL)

static fd_frag_meta_t * mcache;
static uchar *          dcache_base;
static ulong            seq;    /* stem's */
static ulong            seq_rx; /* the next frag to read */

/* next_frag returns the next leader state published, NULL if none */

static fd_yucacl_leader_state_t const *
next_frag( void ) {
  if( seq_rx==seq ) return NULL;
  fd_frag_meta_t const * meta = mcache + fd_mcache_line_idx( seq_rx, LS_DEPTH );
  FD_TEST( meta->seq==seq_rx && meta->sz==sizeof(fd_yucacl_leader_state_t) );
  seq_rx++;
  return fd_chunk_to_laddr_const( dcache_base, meta->chunk );
}

static void
test_leader_state( void ) {

  /* The out link: unreliable (the yucacl tile reads it unreliably) */
  void * mcache_mem = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( LS_DEPTH, 0UL ) );
  FD_TEST( mcache_mem );
  mcache = fd_mcache_join( fd_mcache_new( mcache_mem, LS_DEPTH, 0UL, 0UL ) );
  FD_TEST( mcache );
  ulong data_sz = fd_dcache_req_data_sz( sizeof(fd_yucacl_leader_state_t), LS_DEPTH, 1UL, 1 );
  dcache_base = aligned_alloc( fd_dcache_align(), fd_ulong_align_up( fd_dcache_footprint( data_sz, 0UL ), fd_dcache_align() ) );
  FD_TEST( dcache_base );
  uchar * dcache = fd_dcache_join( fd_dcache_new( dcache_base, data_sz, 0UL ) );
  FD_TEST( dcache );

  fd_frag_meta_t * mcaches[1] = { mcache };
  ulong            depths [1] = { LS_DEPTH };
  ulong            cr_avail[1] = { ULONG_MAX };
  ulong            min_cr_avail = ULONG_MAX;
  int              out_reliable[1] = { 0 };
  fd_stem_context_t stem[1] = {{ .mcaches = mcaches, .seqs = &seq, .depths = depths, .cr_avail = cr_avail,
                                 .min_cr_avail = &min_cr_avail, .out_reliable = out_reliable }};

  fd_pack_ctx_t * ctx = aligned_alloc( alignof(fd_pack_ctx_t), fd_ulong_align_up( sizeof(fd_pack_ctx_t), alignof(fd_pack_ctx_t) ) );
  FD_TEST( ctx );
  memset( ctx, 0, sizeof(fd_pack_ctx_t) );
  fd_clock_tile_init( ctx->clock );
  ctx->leader_slot = ULONG_MAX;

  /* What pack_tile_yucacl_init sets up without the yucacl tile:
     nothing is published */
  ctx->yucacl_out               = (fd_pack_out_ctx_t){ .out_idx = ULONG_MAX };
  ctx->yucacl_last_leader_state = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX };
  ctx->leader_slot              = 42UL;
  pack_tile_yucacl_publish_leader_state( ctx, stem, fd_tickcount() );
  FD_TEST( !seq );

  ulong chunk0 = fd_dcache_compact_chunk0( dcache_base, dcache );
  ctx->yucacl_out = (fd_pack_out_ctx_t){
    .mem     = (fd_wksp_t *)dcache_base,
    .chunk0  = chunk0,
    .wmark   = fd_dcache_compact_wmark( dcache_base, dcache, sizeof(fd_yucacl_leader_state_t) ),
    .chunk   = chunk0,
    .out_idx = 0UL
  };

  /* Not leader: nothing */
  ctx->leader_slot = ULONG_MAX;
  pack_tile_yucacl_publish_leader_state( ctx, stem, fd_tickcount() );
  FD_TEST( !seq );

  /* Slot 42 at its start: published at once, the CU left the slot's
     limit less the block's cost */
  long now_ticks = fd_tickcount();
  long now_ns    = fd_clock_tile_tickcount_to_wallclock( ctx->clock, now_ticks );
  ctx->leader_slot                         = 42UL;
  ctx->slot_end_ns                         = now_ns + 400000000L;
  ctx->limits.slot_max_cost                = 1000UL;
  ctx->_became_leader->slot_start_ns       = now_ns;
  test_cost = 0UL;
  pack_tile_yucacl_publish_leader_state( ctx, stem, now_ticks );
  fd_yucacl_leader_state_t const * ls = next_frag();
  FD_TEST( ls && !next_frag() );
  FD_TEST( ls->slot==42UL && ls->slot_cu_budget_remaining==1000U && ls->slot_end_ns==ctx->slot_end_ns );
  FD_TEST( !ls->has_parent && !ls->parent_slot );
  FD_TEST( fd_yucacl_leader_state_eq( ls, &ctx->yucacl_last_leader_state ) );
  long next = ctx->yucacl_leader_state_next_ticks;
  long interval_ticks = (long)( 5e6*ctx->clock->epoch->w )+1L;
  FD_TEST( next==now_ticks+interval_ticks );

  /* Within 5 ms of it: nothing, whatever changed */
  test_cost = 100UL;
  pack_tile_yucacl_publish_leader_state( ctx, stem, now_ticks );
  pack_tile_yucacl_publish_leader_state( ctx, stem, next-1L );
  FD_TEST( !next_frag() && ctx->yucacl_leader_state_next_ticks==next );

  /* 5 ms after it: the latest CU left as of then */
  pack_tile_yucacl_publish_leader_state( ctx, stem, next );
  ls = next_frag();
  FD_TEST( ls && !next_frag() );
  FD_TEST( ls->slot==42UL && ls->slot_cu_budget_remaining==900U );
  FD_TEST( ctx->yucacl_leader_state_next_ticks==next+interval_ticks );

  /* Unchanged 5 ms later: nothing published, the next sample 5 ms on */
  next = ctx->yucacl_leader_state_next_ticks;
  pack_tile_yucacl_publish_leader_state( ctx, stem, next );
  FD_TEST( !next_frag() && ctx->yucacl_leader_state_next_ticks==next+interval_ticks );

  /* A new slot: at once, within the 5 ms, with the parent replay named */
  ctx->leader_slot                    = 43UL;
  ctx->slot_end_ns                   += 400000000L;
  ctx->_became_leader->has_parent     = 1;
  ctx->_became_leader->parent_slot    = 41UL;
  for( ulong i=0UL; i<32UL; i++ ) ctx->_became_leader->parent_block_id[ i ] = (uchar)( 0xa0UL+i );
  pack_tile_yucacl_publish_leader_state( ctx, stem, next );
  ls = next_frag();
  FD_TEST( ls && !next_frag() );
  FD_TEST( ls->slot==43UL && ls->slot_end_ns==ctx->slot_end_ns );
  FD_TEST( ls->has_parent && ls->parent_slot==41UL && fd_memeq( ls->parent_block_id, ctx->_became_leader->parent_block_id, 32UL ) );

  /* Past the slot's last tick: still 0, so a later state of the slot
     changes nothing */
  next = ctx->yucacl_leader_state_next_ticks;
  ctx->_became_leader->slot_start_ns = fd_clock_tile_tickcount_to_wallclock( ctx->clock, next ) - 100L*6250000L;
  pack_tile_yucacl_publish_leader_state( ctx, stem, next );
  FD_TEST( !next_frag() );

  /* The CU left floored at 0 when the block cost passes the limit */
  next = ctx->yucacl_leader_state_next_ticks;
  test_cost = 1001UL;
  pack_tile_yucacl_publish_leader_state( ctx, stem, next );
  ls = next_frag();
  FD_TEST( ls && ls->slot_cu_budget_remaining==0U );

  /* Each publish in its own chunk, the link wrapping around */
  for( ulong i=0UL; i<3UL*LS_DEPTH; i++ ) {
    ctx->leader_slot = 44UL+i;
    pack_tile_yucacl_publish_leader_state( ctx, stem, next );
    ls = next_frag();
    FD_TEST( ls && ls->slot==44UL+i );
  }

  free( ctx );
  free( fd_dcache_delete( fd_dcache_leave( dcache ) ) );
  free( fd_mcache_delete( fd_mcache_leave( mcache ) ) );
  test_cost = ULONG_MAX;
}

#if FD_USING_GCC && __GNUC__ >= 15
#pragma GCC diagnostic ignored "-Wunterminated-string-initialization"
#endif

FD_IMPORT_BINARY( sample_vote, "src/disco/pack/sample_vote.bin" );

static char const WORK_PROGRAM_ID[ FD_TXN_ACCT_ADDR_SZ ] = "Work Program Id Consumes 1<<j CU";

#define DEPTH (256UL)
#define BANKS (3UL)

static fd_rng_t   _rng[1];
static void *     pack_mem;
static fd_txn_e_t out[ FD_PACK_MAX_TXN_PER_BUNDLE+MAX_TXN_PER_MICROBLOCK ];

/* make_txn writes into txnp a legacy transaction of signer i that writes
   one account per character of writes, reads one per character of
   reads, requests compute CUs at a fee growing with priority (test_pack's
   make_transaction1, without its loaded data size). */

static void
make_txn( fd_txn_p_t * txnp,
          ulong        i,
          uint         compute,
          double       priority,
          char const * writes,
          char const * reads ) {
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
  t->readonly_unsigned_cnt = (uchar)(strlen( reads )+2UL);
  t->acct_addr_cnt         = (ushort)(1UL+strlen( reads )+2UL+strlen( writes ));
  t->acct_addr_off         = FD_TXN_SIGNATURE_SZ+1UL;

  *p = 's'+0x80; fd_memcpy( p+1, &i, sizeof(ulong) ); memset( p+9, 'S', FD_TXN_ACCT_ADDR_SZ-9 ); p += FD_TXN_ACCT_ADDR_SZ;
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

static ulong
sig_id( fd_txn_e_t const * e ) {
  return fd_ulong_load_8( e->txnp->payload+1UL );
}

static fd_pack_t *
new_pack( void ) {
  fd_pack_limits_t limits[1] = {{
    .max_cost_per_block           = 48000000UL,
    .max_write_cost_per_acct      = 12000000UL,
    .max_data_bytes_per_block     = 5UL<<20,
    .max_txn_per_microblock       = MAX_TXN_PER_MICROBLOCK,
    .max_microblocks_per_block    = 1UL<<20,
    .max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK,
  }};
  free( pack_mem );
  pack_mem = aligned_alloc( fd_pack_align(), fd_ulong_align_up( fd_pack_footprint( DEPTH, 1UL, BANKS, limits ), fd_pack_align() ) );
  FD_TEST( pack_mem );
  fd_pack_t * pack = fd_pack_join( fd_pack_new( pack_mem, DEPTH, 1UL, BANKS, limits, NULL, 0UL, _rng ) );
  FD_TEST( pack );
  /* As within a leader rotation, until the pack tile's became_leader
     sets its end: the bundles inserted are not pre-rotation ones */
  fd_pack_set_rotation_end_ns( pack, LONG_MAX );
  return pack;
}

/* ins_arrival is the scheduler arrival time of the bundles the insert_*
   helpers insert, which pack compares with the rotation's end
   (fd_pack_set_rotation_end_ns) */

static long ins_arrival;

/* insert_batch inserts the Yuca batch seq_id of txn_cnt transactions,
   member j of signer id0+j writing writes[j] (each a string) */

static int
insert_batch( fd_pack_t *         pack,
              uint                seq_id,
              ushort              scheduler_gen,
              ulong               txn_cnt,
              int                 revert_on_error,
              ulong               id0,
              char const * const * writes ) {
  fd_txn_e_t * _bundle[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, txn_cnt );
  for( ulong j=0UL; j<txn_cnt; j++ ) {
    make_txn( bundle[ j ]->txnp, id0+j, 10000U, 1.0, writes[ j ], "" );
    bundle[ j ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_YUCA;
    bundle[ j ]->yucacl = (fd_txn_yucacl_t){ .seq_id = seq_id, .scheduler_gen = scheduler_gen, .batch_idx = (uchar)j, .revert_on_error = (uchar)revert_on_error };
  }
  bundle[ 0 ]->txnp->scheduler_arrival_time_nanos = ins_arrival;
  ulong deleted;
  int rc = fd_pack_insert_bundle_fini( pack, bundle, txn_cnt, 1UL /* long expired: ignored */, FD_PACK_IB_TYPE_NONE, NULL, &deleted );
  FD_TEST( !deleted );
  return rc;
}

static int
insert_local( fd_pack_t * pack,
              ulong       id,
              double      priority,
              char const * writes ) {
  fd_txn_e_t * spot = fd_pack_insert_txn_init( pack );
  make_txn( spot->txnp, id, 10000U, priority, writes, "" );
  ulong deleted;
  return fd_pack_insert_txn_fini( pack, spot, 1000UL, &deleted );
}

static int
insert_be_bundle( fd_pack_t * pack,
                  ulong       id,
                  char const * writes ) {
  fd_txn_e_t * _bundle[1];
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, 1UL );
  make_txn( bundle[ 0 ]->txnp, id, 10000U, 10.0, writes, "" );
  ulong deleted;
  uchar meta = 0;
  return fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, FD_PACK_IB_TYPE_NONE, &meta, &deleted );
}

/* sched is one schedule on bank as the pack tile does it in client mode:
   the candidate peeked, YUCA_READY added if ready */

#define CLIENT (FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_TXN|FD_PACK_SCHEDULE_YUCA_ONLY)

static ulong
sched( fd_pack_t * pack,
       ulong       bank,
       int         flags,
       int         ready ) {
  ulong hint;
  fd_pack_peek_bundle_candidate( pack, !!(flags & FD_PACK_SCHEDULE_YUCA_ONLY), &hint );
  if( ready ) flags |= FD_PACK_SCHEDULE_YUCA_READY;
  return fd_pack_schedule_next_microblock_with_bundle_hint( pack, 1500000UL, bank, flags, hint, out );
}

static void
test_fifo( void ) {
  fd_pack_t * pack = new_pack();

  /* The builder's order, not the fee, whatever pack thinks of them;
     local transactions and Block Engine bundles wait (here a better
     paying one of each) */
  static char const * w[5][1] = { {"A"}, {"B"}, {"C"}, {"D"}, {"E"} };
  for( uint s=0U; s<5U; s++ ) FD_TEST( insert_batch( pack, 10U+s, 3, 1UL, (int)(s&1U), 100UL+s, w[ s ] )>=0 );
  FD_TEST( insert_local    ( pack, 900UL, 12.0, "L" )>=0 );
  FD_TEST( insert_be_bundle( pack, 901UL,       "M" )>=0 );
  fd_pack_set_initializer_bundles_ready( pack );

  ulong hint;
  fd_txn_e_t const * cand = fd_pack_peek_bundle_candidate( pack, 1, &hint );
  FD_TEST( cand && cand->yucacl.seq_id==10U && hint!=ULONG_MAX );

  /* Stock pack never sees a batch: its own bundle and transaction go,
     the batches wait */
  int stock = FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_TXN;
  cand = fd_pack_peek_bundle_candidate( pack, 0, &hint );
  FD_TEST( cand && sig_id( cand )==901UL );
  FD_TEST( sched( pack, 0UL, stock, 0 )==1UL && sig_id( out )==901UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 0UL, stock, 1 )==1UL && sig_id( out )==900UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 0UL, stock, 1 )==0UL );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==5UL );

  for( uint s=0U; s<5U; s++ ) {
    fd_pack_microblock_complete( pack, 0UL );
    FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL );
    FD_TEST( out[ 0 ].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA );
    FD_TEST( out[ 0 ].yucacl.seq_id==10U+s && out[ 0 ].yucacl.scheduler_gen==3 && !out[ 0 ].yucacl.batch_idx );
    FD_TEST( sig_id( out )==100UL+s );
    /* an atomic batch leaves as a bundle, the others as transactions */
    FD_TEST( !!(out[ 0 ].txnp->flags & FD_TXN_P_FLAGS_BUNDLE)==(int)(s&1U) );
  }
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==0UL );
  FD_TEST( !fd_pack_avail_txn_cnt( pack ) );
}

static void
test_atomic( void ) {
  fd_pack_t * pack = new_pack();

  static char const * w3[3] = { "A", "B", "A" };
  static char const * w1[1] = { "C" };
  FD_TEST( insert_batch( pack, 1U, 0, 3UL, 1, 10UL, w3 )>=0 );
  FD_TEST( insert_batch( pack, 2U, 0, 1UL, 1, 20UL, w1 )>=0 );

  /* Whole, in order, in one microblock */
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==3UL );
  for( ulong j=0UL; j<3UL; j++ ) {
    FD_TEST( sig_id( out+j )==10UL+j );
    FD_TEST( out[ j ].yucacl.seq_id==1U && out[ j ].yucacl.batch_idx==j && out[ j ].yucacl.revert_on_error );
    FD_TEST( out[ j ].txnp->flags & FD_TXN_P_FLAGS_BUNDLE );
  }

  /* YUCA_SINGLE alone takes a one transaction batch, never more */
  FD_TEST( insert_batch( pack, 3U, 0, 3UL, 1, 30UL, w3 )>=0 );
  int single = FD_PACK_SCHEDULE_YUCA_ONLY|FD_PACK_SCHEDULE_YUCA_SINGLE;
  FD_TEST( sched( pack, 1UL, single, 1 )==1UL && out[ 0 ].yucacl.seq_id==2U );
  fd_pack_microblock_complete( pack, 1UL );
  FD_TEST( sched( pack, 1UL, single, 1 )==0UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 1UL, single|FD_PACK_SCHEDULE_BUNDLE, 1 )==3UL && out[ 0 ].yucacl.seq_id==3U );
}

static void
test_head_blocks( void ) {
  fd_pack_t * pack = new_pack();

  static char const * wa[1] = { "A" };
  static char const * wc[1] = { "C" };
  FD_TEST( insert_batch( pack, 1U, 0, 1UL, 1, 10UL, wa )>=0 );
  FD_TEST( insert_batch( pack, 2U, 0, 1UL, 1, 20UL, wa )>=0 );
  FD_TEST( insert_batch( pack, 3U, 0, 1UL, 1, 30UL, wc )>=0 );

  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==1U );

  /* Batch 2 conflicts with batch 1 on execle 0: the schedule gives
     execle 1 nothing (batch 3 is the caller's to find,
     fd_pack_yucacl_peek_overtake) */
  FD_TEST( sched( pack, 1UL, CLIENT, 1 )==0UL );
  FD_TEST( sched( pack, 1UL, FD_PACK_SCHEDULE_YUCA_ONLY|FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_YUCA_SINGLE, 1 )==0UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 1UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==2U );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==3U );
}

/* t_insert_rw inserts a one transaction batch of signer id that
   writes one account per character of writes and reads one per
   character of reads */

static uint t_rw_compute = 10000U; /* the CUs it requests */

static void
t_insert_rw( fd_pack_t *  pack,
             uint         seq_id,
             ulong        id,
             char const * writes,
             char const * reads ) {
  fd_txn_e_t * _bundle[ 1 ];
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, 1UL );
  make_txn( bundle[ 0 ]->txnp, id, t_rw_compute, 1.0, writes, reads );
  bundle[ 0 ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_YUCA;
  bundle[ 0 ]->yucacl = (fd_txn_yucacl_t){ .seq_id = seq_id, .revert_on_error = 1 };
  ulong deleted;
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1UL, FD_PACK_IB_TYPE_NONE, NULL, &deleted )>=0 );
}

/* t_insert_wide inserts a batch of 5 transactions that write 30
   accounts each, all its own (of tag), but the first, A, if shared */

static void
t_insert_wide( fd_pack_t * pack,
               uint        seq_id,
               ulong       id0,
               uchar       tag,
               int         shared ) {
  fd_txn_e_t * _bundle[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, 5UL );
  for( ulong j=0UL; j<5UL; j++ ) {
    make_txn( bundle[ j ]->txnp, id0+j, 10000U, 1.0, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcd", "" );
    for( ulong k=( shared && !j ); k<30UL; k++ ) {
      uchar * acct = bundle[ j ]->txnp->payload+1UL+FD_TXN_SIGNATURE_SZ+FD_TXN_ACCT_ADDR_SZ*(1UL+k);
      acct[ 1 ] = tag;
      acct[ 2 ] = (uchar)j;
    }
    bundle[ j ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_YUCA;
    bundle[ j ]->yucacl = (fd_txn_yucacl_t){ .seq_id = seq_id, .batch_idx = (uchar)j, .revert_on_error = 1 };
  }
  ulong deleted;
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 5UL, 1UL, FD_PACK_IB_TYPE_NONE, NULL, &deleted )>=0 );
}

/* t_over_new starts a pack with a batch (seq_id 1) writing A and B in
   flight on bank 0, in a block of lim's limits if lim.  t_over returns
   the seq_id of the batch the search finds free to run ahead of the
   head (fd_pack_yucacl_peek_overtake), 0 if none.  The search changes
   nothing, the head still conflicts, and the schedule that follows
   with its hint takes that very batch, whole, on bank 1. */

static ulong t_over_cost; /* the cost of the batch in flight */

static fd_pack_t *
t_over_new( fd_pack_limits_t const * lim ) {
  fd_pack_t * pack = new_pack();
  if( lim ) fd_pack_set_block_limits( pack, lim );
  static char const * w_ab[2] = { "A", "B" };
  FD_TEST( insert_batch( pack, 1U, 0, 2UL, 1, 10UL, w_ab )>=0 );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==2UL );
  t_over_cost = fd_pack_current_block_cost( pack );
  return pack;
}

static uint
t_over( fd_pack_t * pack ) {
  ulong avail = fd_pack_avail_txn_cnt( pack );
  FD_TEST( sched( pack, 1UL, CLIENT, 1 )==0UL && fd_pack_yucacl_head_conflicts( pack ) );
  ulong hint;
  fd_txn_e_t const * cand = fd_pack_yucacl_peek_overtake( pack, &hint );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==avail && !!cand==( hint!=ULONG_MAX ) );
  if( !cand ) return 0U;
  uint  seq_id = cand->yucacl.seq_id;
  ulong cnt    = fd_pack_schedule_next_microblock_with_bundle_hint( pack, 1500000UL, 1UL, CLIENT|FD_PACK_SCHEDULE_YUCA_READY, hint, out );
  FD_TEST( cnt && fd_pack_avail_txn_cnt( pack )==avail-cnt );
  for( ulong j=0UL; j<cnt; j++ ) FD_TEST( out[ j ].yucacl.seq_id==seq_id && out[ j ].yucacl.batch_idx==j );
  return seq_id;
}

/* t_over1: the search with the head writing head_w and reading head_r
   and one batch (seq_id 3) behind it writing next_w and reading
   next_r */

static uint
t_over1( char const * head_w,
         char const * head_r,
         char const * next_w,
         char const * next_r ) {
  fd_pack_t * pack = t_over_new( NULL );
  t_insert_rw( pack, 2U, 20UL, head_w, head_r );
  t_insert_rw( pack, 3U, 30UL, next_w, next_r );
  return t_over( pack );
}

static void
test_overtake( void ) {
  fd_pack_t * pack = new_pack();
  static char const * w_a[1] = { "A" };
  ulong hint;
  FD_TEST( !fd_pack_yucacl_peek_overtake( pack, &hint ) && hint==ULONG_MAX );
  FD_TEST( insert_batch( pack, 1U, 0, 1UL, 1, 10UL, w_a )>=0 );
  FD_TEST( !fd_pack_yucacl_peek_overtake( pack, &hint ) && hint==ULONG_MAX ); /* a head alone */
  FD_TEST( !fd_pack_yucacl_head_conflicts( pack ) );

  /* The Yuca initializer at the head: what waits behind it is a batch,
     no reorder of batches */
  pack = new_pack();
  fd_txn_e_t * _ib[ 1 ];
  fd_txn_e_t * const * ib = fd_pack_insert_bundle_init( pack, _ib, 1UL );
  make_txn( ib[ 0 ]->txnp, 5UL, 10000U, 1.0, "T", "" );
  ib[ 0 ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_YUCA;
  ulong deleted;
  FD_TEST( fd_pack_insert_bundle_fini( pack, ib, 1UL, 1UL, FD_PACK_IB_TYPE_YUCACL, NULL, &deleted )>=0 );
  static char const * w_c[1] = { "C" };
  FD_TEST( insert_batch( pack, 1U, 0, 1UL, 1, 10UL, w_c )>=0 );
  FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint )->txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE );
  FD_TEST( !fd_pack_yucacl_peek_overtake( pack, &hint ) && hint==ULONG_MAX );

  /* The head writes A, in flight.  The batch behind it against the
     work in flight and against the head: an account both use that
     either writes blocks it, whichever of the two writes */
  FD_TEST( t_over1( "A",  "",  "C", ""  )==3U ); /* disjoint */
  FD_TEST( t_over1( "A",  "",  "C", "E" )==3U );
  FD_TEST( t_over1( "A",  "",  "B", ""  )==0U ); /* writes what is in flight */
  FD_TEST( t_over1( "A",  "",  "C", "B" )==0U ); /* reads what is in flight, written */
  FD_TEST( t_over1( "AD", "",  "D", ""  )==0U ); /* writes what the head writes */
  FD_TEST( t_over1( "AD", "",  "C", "D" )==0U ); /* reads what the head writes */
  FD_TEST( t_over1( "A",  "D", "D", ""  )==0U ); /* writes what the head reads */
  FD_TEST( t_over1( "A",  "D", "C", "D" )==3U ); /* both only read it */

  /* A batch passed over is ahead as the head is: the third runs if it
     shares nothing with the head nor with the second, and the batches
     that share an account keep their order */
  pack = t_over_new( NULL );
  t_insert_rw( pack, 2U, 20UL, "AD", ""  );
  t_insert_rw( pack, 3U, 30UL, "DE", "GK" ); /* blocked by the head's D */
  t_insert_rw( pack, 4U, 40UL, "E",  ""  ); /* writes what the third writes */
  t_insert_rw( pack, 5U, 50UL, "H",  "E" ); /* reads what the third writes */
  t_insert_rw( pack, 6U, 60UL, "G",  ""  ); /* writes what the third reads */
  t_insert_rw( pack, 7U, 70UL, "F",  "K" ); /* reads what the third reads */
  t_insert_rw( pack, 8U, 80UL, "F",  ""  ); /* free now, but the seventh, also free, is first */
  FD_TEST( t_over( pack )==7U );
  FD_TEST( t_over( pack )==0U ); /* the eighth writes F, now in flight */
  fd_pack_microblock_complete( pack, 1UL );
  FD_TEST( t_over( pack )==8U );
  fd_pack_microblock_complete( pack, 1UL );
  FD_TEST( t_over( pack )==0U );
  /* The rest in the builder's order, each once the one before it that
     it shares an account with is done */
  fd_pack_microblock_complete( pack, 0UL );
  for( uint s=2U; s<=6U; s++ ) {
    FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==s );
    fd_pack_microblock_complete( pack, 0UL );
  }
  FD_TEST( !fd_pack_avail_txn_cnt( pack ) );

  /* An atomic batch runs ahead whole */
  pack = t_over_new( NULL );
  t_insert_rw( pack, 2U, 20UL, "A", "" );
  static char const * w_cdc[3] = { "C", "D", "C" };
  FD_TEST( insert_batch( pack, 3U, 0, 3UL, 1, 30UL, w_cdc )>=0 );
  FD_TEST( t_over( pack )==3U && fd_pack_avail_txn_cnt( pack )==1UL );
  /* and not at all if one member is blocked */
  pack = t_over_new( NULL );
  t_insert_rw( pack, 2U, 20UL, "A", "" );
  static char const * w_cdb[3] = { "C", "D", "B" };
  FD_TEST( insert_batch( pack, 3U, 0, 3UL, 1, 30UL, w_cdb )>=0 );
  t_insert_rw( pack, 4U, 40UL, "D", "" ); /* behind the blocked batch's D */
  FD_TEST( t_over( pack )==0U );

  /* The block keeps room for every batch passed: a batch that fits
     alone does not run if the head then would not (microblocks, data
     bytes; each transaction here is of the same size) */
  for( ulong k=0UL; k<4UL; k++ ) {
    fd_pack_limits_t lim[1];
    fd_pack_get_block_limits( new_pack(), NULL, lim );
    ulong room = k&1UL; /* for the head too */
    ulong sz   = out[ 0 ].txnp->payload_sz+48UL; /* fd_pack.c's MICROBLOCK_DATA_OVERHEAD */
    if( k<2UL ) lim->max_microblocks_per_block = 2UL+1UL+room; /* 2 in flight */
    else        lim->max_data_bytes_per_block  = 2UL*sz+sz+sz/2UL+room*sz;
    pack = t_over_new( lim );
    t_insert_rw( pack, 2U, 20UL, "A", "" );
    t_insert_rw( pack, 3U, 30UL, "C", "" );
    FD_TEST( t_over( pack )==fd_uint_if( (int)room, 3U, 0U ) );
  }

  /* and the block's cost: 22 large transactions ran, then room for
     one small one and a half, or two and a half */
  for( ulong room=0UL; room<2UL; room++ ) {
    pack = new_pack();
    t_rw_compute = 1400000U;
    for( ulong k=0UL; k<22UL; k++ ) {
      char w[2] = { (char)( 'a'+(char)k ), 0 };
      t_insert_rw( pack, 100U+(uint)k, 1000UL+k, w, "" );
      FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL );
      fd_pack_microblock_complete( pack, 0UL );
    }
    t_rw_compute = 10000U;
    ulong before = fd_pack_current_block_cost( pack );
    static char const * w_ab[2] = { "A", "B" };
    FD_TEST( insert_batch( pack, 1U, 0, 2UL, 1, 10UL, w_ab )>=0 );
    FD_TEST( sched( pack, 0UL, CLIENT, 1 )==2UL );
    ulong cost = ( fd_pack_current_block_cost( pack )-before )/2UL;
    fd_pack_limits_t lim[1];
    fd_pack_get_block_limits( pack, NULL, lim );
    lim->max_cost_per_block = fd_pack_current_block_cost( pack )+cost+cost/2UL+room*cost;
    fd_pack_set_block_limits( pack, lim );
    t_insert_rw( pack, 2U, 20UL, "A", "" );
    t_insert_rw( pack, 3U, 30UL, "C", "" );
    FD_TEST( t_over( pack )==fd_uint_if( (int)room, 3U, 0U ) );
  }

  /* An account's write cost limit: C, written 7 or 8 times before */
  for( ulong prior=7UL; prior<=8UL; prior++ ) {
    pack = new_pack();
    t_rw_compute = 1400000U;
    for( ulong k=0UL; k<prior; k++ ) {
      t_insert_rw( pack, 100U+(uint)k, 1000UL+k, "C", "" );
      FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL );
      fd_pack_microblock_complete( pack, 0UL );
    }
    static char const * w_ab[2] = { "A", "B" };
    FD_TEST( insert_batch( pack, 1U, 0, 2UL, 1, 10UL, w_ab )>=0 );
    FD_TEST( sched( pack, 0UL, CLIENT, 1 )==2UL );
    t_insert_rw( pack, 2U, 20UL, "A", "" );
    t_insert_rw( pack, 3U, 30UL, "C", "" );
    t_rw_compute = 10000U;
    FD_TEST( t_over( pack )==fd_uint_if( prior==7UL, 3U, 0U ) );
  }

  /* The lookahead ends FD_PACK_YUCACL_OVERTAKE_BATCH_MAX batches behind
     the head */
  for( ulong extra=0UL; extra<2UL; extra++ ) {
    pack = t_over_new( NULL );
    t_insert_rw( pack, 2U, 20UL, "A", "" );
    for( ulong k=0UL; k<FD_PACK_YUCACL_OVERTAKE_BATCH_MAX-1UL+extra; k++ ) t_insert_rw( pack, 10U+(uint)k, 100UL+k, "A", "" );
    t_insert_rw( pack, 3U, 30UL, "C", "" );
    FD_TEST( t_over( pack )==fd_uint_if( !extra, 3U, 0U ) );
  }

  /* or once the batches passed use FD_PACK_YUCACL_OVERTAKE_ACCT_MAX
     accounts: three wide ones behind the head are more, two are not */
  for( ulong extra=0UL; extra<2UL; extra++ ) {
    pack = t_over_new( NULL );
    t_insert_wide( pack, 2U, 200UL, 1, 1 );
    for( ulong k=0UL; k<2UL+extra; k++ ) t_insert_wide( pack, 10U+(uint)k, 300UL+100UL*k, (uchar)(2UL+k), 1 );
    t_insert_rw( pack, 3U, 30UL, "z", "" );
    FD_TEST( t_over( pack )==fd_uint_if( !extra, 3U, 0U ) );
  }

  /* A Block Engine bundle kept behind the batches is never taken, nor
     passed */
  pack = t_over_new( NULL );
  fd_pack_set_yucacl_owned( pack, 1 );
  t_insert_rw( pack, 2U, 20UL, "A", "" );
  FD_TEST( insert_be_bundle( pack, 901UL, "M" )>=0 );
  FD_TEST( t_over( pack )==0U );
}

static void
test_votes_are_transactions( void ) {
  fd_pack_t * pack = new_pack();

  fd_txn_e_t * spot = fd_pack_insert_txn_init( pack );
  make_vote( spot->txnp, 0UL );
  ulong deleted;
  FD_TEST( fd_pack_insert_txn_fini( pack, spot, 1000UL, &deleted )>=0 );
  FD_TEST( insert_local( pack, 900UL, 12.0, "L" )>=0 );

  /* Pack has no vote lane: client mode schedules neither the vote nor
     the local transaction, stock pack both */
  FD_TEST( sched( pack, 0UL, CLIENT, 0 )==0UL );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==0UL );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
  FD_TEST( sched( pack, 0UL, FD_PACK_SCHEDULE_TXN, 0 )==2UL );
  FD_TEST( !fd_pack_avail_txn_cnt( pack ) );
}

static void
test_ready( void ) {
  fd_pack_t * pack = new_pack();

  static char const * wa[1] = { "A" };
  FD_TEST( insert_batch( pack, 1U, 0, 1UL, 1, 10UL, wa )>=0 );

  /* Not without YUCA_READY, nor in stock mode */
  FD_TEST( sched( pack, 0UL, CLIENT, 0 )==0UL );
  FD_TEST( sched( pack, 0UL, FD_PACK_SCHEDULE_BUNDLE, 0 )==0UL );
  FD_TEST( sched( pack, 0UL, FD_PACK_SCHEDULE_BUNDLE, 1 )==0UL ); /* the hint is of the other mode */

  /* A hint does not outlive a change to pack: readiness was for another
     candidate */
  ulong hint;
  FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint ) );
  FD_TEST( insert_local( pack, 900UL, 12.0, "L" )>=0 );
  FD_TEST( !fd_pack_schedule_next_microblock_with_bundle_hint( pack, 1500000UL, 0UL, CLIENT|FD_PACK_SCHEDULE_YUCA_READY, hint, out ) );
  FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint ) );
  FD_TEST( !fd_pack_schedule_next_microblock_with_bundle_hint( pack, 1500000UL, 0UL, CLIENT|FD_PACK_SCHEDULE_YUCA_READY, ULONG_MAX, out ) );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==1U );

  /* Expiry never takes a batch: its slot does */
  FD_TEST( insert_batch( pack, 2U, 0, 1UL, 1, 20UL, wa )>=0 );
  fd_pack_expire_before( pack, 100000UL );
  FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint ) );
}

static void
test_defer_budget( void ) {
  fd_pack_t * pack = new_pack();

  /* One microblock left in the block: a batch of two never fits */
  fd_pack_limits_t lim[1];
  fd_pack_get_block_limits( pack, NULL, lim );
  lim->max_microblocks_per_block = 1UL;
  fd_pack_set_block_limits( pack, lim );

  /* Batch 2 comes after batch 1, on its account, and would fit */
  static char const * w2[2] = { "A", "B" };
  static char const * w1[1] = { "A" };
  FD_TEST( insert_batch( pack, 1U, 0, 2UL, 1, 10UL, w2 )>=0 );
  FD_TEST( insert_batch( pack, 2U, 0, 1UL, 1, 20UL, w1 )>=0 );

  /* No execle's failures defer a batch: batch 1 holds the head, far
     past upstream's FD_PACK_SKIP_CNT, and batch 2 never runs past it */
  ulong hint;
  int secondary = FD_PACK_SCHEDULE_YUCA_ONLY|FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_YUCA_SINGLE;
  for( ulong k=0UL; k<200UL; k++ ) {
    FD_TEST( !sched( pack, 1UL, secondary, 1 ) );
    FD_TEST( !sched( pack, 0UL, CLIENT,    1 ) );
    fd_txn_e_t const * cand = fd_pack_peek_bundle_candidate( pack, 1, &hint );
    FD_TEST( cand && cand->yucacl.seq_id==1U );
  }

  /* Once it is gone (the pack tile answers it), batch 2 is the head */
  fd_txn_p_t txnp[1];
  make_txn( txnp, 10UL, 10000U, 1.0, "", "" );
  FD_TEST( fd_pack_delete_yucacl_bundle( pack, (fd_ed25519_sig_t const *)(void const *)( txnp->payload+1UL ), 1U, 0 )==2UL );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==2U );
}

static void
test_lookup( void ) {
  fd_pack_t * pack = new_pack();

  static char const * w2[2] = { "A", "B" };
  FD_TEST( insert_batch( pack, 7U, 2, 2UL, 1, 10UL, w2 )>=0 );
  fd_txn_e_t const * cand;
  ulong hint;
  FD_TEST( (cand = fd_pack_peek_bundle_candidate( pack, 1, &hint )) );
  fd_ed25519_sig_t sig0; fd_memcpy( sig0, cand->txnp->payload+1UL, 64UL );
  fd_ed25519_sig_t sig1; fd_memcpy( sig1, sig0, 64UL ); ulong id1 = 11UL; fd_memcpy( sig1, &id1, 8UL );

  FD_TEST(  fd_pack_contains_yucacl_bundle( pack, (fd_ed25519_sig_t const *)&sig0, 7U, 2, 1 ) );
  FD_TEST( !fd_pack_contains_yucacl_bundle( pack, (fd_ed25519_sig_t const *)&sig0, 8U, 2, 1 ) );
  FD_TEST( !fd_pack_contains_yucacl_bundle( pack, (fd_ed25519_sig_t const *)&sig0, 7U, 3, 1 ) );
  FD_TEST(  fd_pack_contains_yucacl_bundle( pack, (fd_ed25519_sig_t const *)&sig0, 0U, 0, 0 ) );
  FD_TEST( !fd_pack_contains_yucacl_bundle( pack, (fd_ed25519_sig_t const *)&sig1, 0U, 0, 0 ) ); /* a later member */

  FD_TEST( !fd_pack_delete_yucacl_bundle( pack, (fd_ed25519_sig_t const *)&sig0, 8U, 2 ) );
  FD_TEST( fd_pack_delete_yucacl_bundle( pack, (fd_ed25519_sig_t const *)&sig0, 7U, 2 )==2UL );
  FD_TEST( !fd_pack_avail_txn_cnt( pack ) );
}

/* Batches streaming in without pending bundles ever going empty, past
   the ordinal space: still in order (Jito's fba185dc0) */

static void
test_ordinal_rebase( void ) {
  fd_pack_t * pack = new_pack();

  static char const * w[2][1] = { {"A"}, {"B"} };
  uint next_in  = 0U;
  uint next_out = 0U;
  for( ; next_in<3U; next_in++ ) FD_TEST( insert_batch( pack, next_in, 0, 1UL, 1, next_in, w[ next_in&1U ] )>=0 );
  for( ulong k=0UL; k<320000UL; k++ ) {
    fd_pack_microblock_complete( pack, 0UL );
    ulong cnt = sched( pack, 0UL, CLIENT, 1 );
    if( FD_UNLIKELY( cnt!=1UL || out[ 0 ].yucacl.seq_id!=next_out ) ) FD_LOG_ERR(( "at %lu: %lu scheduled, seq_id %u, expected %u", k, cnt, out[ 0 ].yucacl.seq_id, next_out ));
    next_out++;
    FD_TEST( insert_batch( pack, next_in, 0, 1UL, 1, next_in, w[ next_in&1U ] )>=0 );
    next_in++;
    if( !(k%100UL) ) { /* a block holds a few hundred */
      fd_pack_microblock_complete( pack, 0UL );
      fd_pack_end_block( pack );
    }
  }
}

/* insert_be inserts a Block Engine bundle (or initializer, ib) of
   strlen(writes) transactions, member j of signer id0+j writing
   writes[j] */

static int
insert_be( fd_pack_t *  pack,
           ulong        id0,
           char const * writes,
           int          ib ) {
  ulong cnt = strlen( writes );
  fd_txn_e_t * _bundle[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, cnt );
  for( ulong j=0UL; j<cnt; j++ ) {
    char w[2] = { writes[ j ], 0 };
    make_txn( bundle[ j ]->txnp, id0+j, 10000U, 10.0, w, "" );
    bundle[ j ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BUNDLE;
  }
  bundle[ 0 ]->txnp->scheduler_arrival_time_nanos = ins_arrival;
  ulong deleted;
  uchar meta = 0;
  return fd_pack_insert_bundle_fini( pack, bundle, cnt, 1000UL, ib, &meta, &deleted );
}

static fd_ed25519_sig_t const *
sig_of( ulong          id,
        fd_txn_p_t *   txnp ) {
  make_txn( txnp, id, 10000U, 1.0, "", "" );
  return (fd_ed25519_sig_t const *)(void const *)( txnp->payload+1UL );
}

#define BE_KEPT      FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_KEPT_IDX
#define BE_HANDBACK  FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_SCHEDULED_AFTER_HANDBACK_IDX
#define BE_TAKEOVER  FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_DELETED_AT_TAKEOVER_IDX
#define BE_EVICTED   FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_EVICTED_FOR_BATCH_IDX

#define STOCK (FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_TXN)

/* The Block Engine bundles around the builder's ownership: deleted when
   it takes the block, but for a batch or an initializer; kept while it
   builds, behind every batch whenever either came; stock again, first
   and in order, once it gives the block back */

static void
test_keep( void ) {
  fd_pack_t * pack = new_pack();
  ulong const * m = fd_pack_yucacl_be_bundle_metrics( pack );
  static char const * w[1] = { "A" };
  fd_txn_p_t txnp[1];
  ulong hint;

  FD_TEST( insert_be   ( pack, 900UL, "M",  FD_PACK_IB_TYPE_NONE   )>=0 );
  FD_TEST( insert_batch( pack, 1U, 0, 1UL, 1, 10UL, w )>=0 );
  FD_TEST( insert_be   ( pack, 901UL, "NO", FD_PACK_IB_TYPE_NONE   )>=0 );
  FD_TEST( insert_be   ( pack, 950UL, "I",  FD_PACK_IB_TYPE_NORMAL )>=0 );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==5UL );
  FD_TEST( fd_pack_delete_non_yucacl_bundles( pack )==3UL );
  FD_TEST( m[ BE_TAKEOVER ]==2UL && fd_pack_avail_txn_cnt( pack )==2UL && !fd_pack_bundle_evicted_cnt( pack ) );
  FD_TEST( fd_pack_contains_initializer_bundle( pack, sig_of( 950UL, txnp ), 0 ) );
  FD_TEST( fd_pack_contains_yucacl_bundle( pack, sig_of( 10UL, txnp ), 1U, 0, 1 ) );
  FD_TEST( fd_pack_delete_transaction( pack, sig_of( 950UL, txnp ) )==1UL );

  fd_pack_set_yucacl_owned( pack, 1 );
  FD_TEST( insert_be   ( pack, 910UL, "P",  FD_PACK_IB_TYPE_NONE )>=0 );
  FD_TEST( insert_be   ( pack, 911UL, "QR", FD_PACK_IB_TYPE_NONE )>=0 );
  FD_TEST( insert_batch( pack, 2U, 0, 1UL, 1, 20UL, w )>=0 );
  FD_TEST( m[ BE_KEPT ]==2UL );

  /* Stock pack would skip the batches; client mode takes both and then
     finds nothing */
  fd_txn_e_t const * cand = fd_pack_peek_bundle_candidate( pack, 0, &hint );
  FD_TEST( cand && sig_id( cand )==910UL );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==1U );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==2U );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( !fd_pack_peek_bundle_candidate( pack, 1, &hint ) && hint==ULONG_MAX );
  FD_TEST( !sched( pack, 0UL, CLIENT, 1 ) && fd_pack_avail_txn_cnt( pack )==3UL );

  /* Ownership across slots: still kept */
  fd_pack_end_block( pack );
  FD_TEST( !fd_pack_peek_bundle_candidate( pack, 1, &hint ) );
  FD_TEST( insert_batch( pack, 3U, 0, 1UL, 1, 30UL, w )>=0 );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==3U );
  fd_pack_microblock_complete( pack, 0UL );

  /* The hand-back: the kept bundles first, in order, then one that came
     after */
  fd_pack_set_yucacl_owned( pack, 0 );
  FD_TEST( insert_be( pack, 920UL, "S", FD_PACK_IB_TYPE_NONE )>=0 );
  fd_pack_set_initializer_bundles_ready( pack );
  FD_TEST( sched( pack, 0UL, STOCK, 0 )==1UL && sig_id( out )==910UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 0UL, STOCK, 0 )==2UL && sig_id( out )==911UL && sig_id( out+1 )==912UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 0UL, STOCK, 0 )==1UL && sig_id( out )==920UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( m[ BE_HANDBACK ]==2UL && !fd_pack_avail_txn_cnt( pack ) );

  /* Owned again with nothing kept left: a bundle that came after the
     hand-back counts as stock */
  FD_TEST( insert_be( pack, 930UL, "T", FD_PACK_IB_TYPE_NONE )>=0 );
  FD_TEST( insert_be( pack, 931UL, "U", FD_PACK_IB_TYPE_NONE )>=0 );
  FD_TEST( sched( pack, 0UL, STOCK, 0 )==1UL && sig_id( out )==930UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( m[ BE_HANDBACK ]==2UL );
  /* A batch that came before pack saw the takeover, its ordinal past the
     kept band's start (the stock ordinals went on past the kept ones):
     still ahead of what is kept next, and a bundle of its own */
  FD_TEST( insert_batch( pack, 4U, 0, 1UL, 1, 40UL, w )>=0 );
  FD_TEST( fd_pack_delete_non_yucacl_bundles( pack )==1UL && m[ BE_TAKEOVER ]==3UL );
  fd_pack_set_yucacl_owned( pack, 1 );
  FD_TEST( insert_be   ( pack, 940UL, "V", FD_PACK_IB_TYPE_NONE )>=0 );
  FD_TEST( insert_be   ( pack, 941UL, "W", FD_PACK_IB_TYPE_NONE )>=0 );
  FD_TEST( insert_batch( pack, 5U, 0, 1UL, 1, 50UL, w )>=0 );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==4U );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==5U );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( !fd_pack_peek_bundle_candidate( pack, 1, &hint ) && fd_pack_avail_txn_cnt( pack )==2UL );
  fd_pack_set_yucacl_owned( pack, 0 );
  FD_TEST( sched( pack, 0UL, STOCK, 0 )==1UL && sig_id( out )==940UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 0UL, STOCK, 0 )==1UL && sig_id( out )==941UL );
  FD_TEST( m[ BE_HANDBACK ]==4UL );
  fd_pack_microblock_complete( pack, 0UL );

  /* Pending bundles went empty: stock ordinals start over and, past the
     kept band's start, are never taken for kept ones */
  FD_TEST( insert_be( pack, 1000000UL, "X", FD_PACK_IB_TYPE_NONE )>=0 );
  for( ulong k=0UL; k<FD_PACK_KEPT_BUNDLE_IDX0+8UL; k++ ) {
    FD_TEST( insert_be( pack, 1000000UL+k+1UL, "X", FD_PACK_IB_TYPE_NONE )>=0 );
    FD_TEST( sched( pack, 0UL, STOCK, 0 )==1UL && sig_id( out )==1000000UL+k );
    fd_pack_microblock_complete( pack, 0UL );
    if( !(k%100UL) ) { fd_pack_end_block( pack ); fd_pack_set_initializer_bundles_ready( pack ); }
  }
  FD_TEST( m[ BE_HANDBACK ]==4UL );
}

/* Upstream's pre-rotation bundles and client mode.  Upstream keeps a
   bundle that arrives at or past the rotation's end in one of 16
   treaps of its own, for the next rotation, and schedules those only
   when no other bundle is ready.  Here every insert arrives past the
   end.  A Yuca batch is a batch all the same (one at its slot's tail):
   tracked, the Yuca-only candidate, deleted by its identity.  A Block
   Engine bundle while the builder does not own the block is a
   pre-rotation one, which the takeover deletes with the others; while
   it owns the block it is kept, as any other, and the hand-back makes
   it stock.  Yuca-only scheduling never falls back to a pre-rotation
   bundle; stock scheduling does, as upstream. */

static void
test_pre_rotation( void ) {
  fd_pack_t * pack = new_pack();
  ulong const * m = fd_pack_yucacl_be_bundle_metrics( pack );
  static char const * w[1] = { "A" };
  fd_txn_p_t txnp[1];
  ulong hint;
  fd_pack_set_rotation_end_ns( pack, 1000L );
  ins_arrival = 2000L;

  FD_TEST( insert_batch( pack, 1U, 0, 1UL, 1, 10UL, w )>=0 );
  FD_TEST( fd_pack_contains_yucacl_bundle( pack, sig_of( 10UL, txnp ), 1U, 0, 1 ) );
  fd_txn_e_t const * cand = fd_pack_peek_bundle_candidate( pack, 1, &hint );
  FD_TEST( cand && cand->yucacl.seq_id==1U );
  FD_TEST( fd_pack_delete_yucacl_bundle( pack, sig_of( 10UL, txnp ), 1U, 0 )==1UL && !fd_pack_avail_txn_cnt( pack ) );

  FD_TEST( insert_be( pack, 900UL, "M", FD_PACK_IB_TYPE_NONE )>=0 );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==1UL && !fd_pack_peek_bundle_candidate( pack, 0, &hint ) ); /* not a pending bundle */
  FD_TEST( fd_pack_delete_non_yucacl_bundles( pack )==1UL && m[ BE_TAKEOVER ]==1UL && !fd_pack_avail_txn_cnt( pack ) );

  fd_pack_set_initializer_bundles_ready( pack );
  fd_pack_set_yucacl_owned( pack, 1 );
  FD_TEST( insert_be( pack, 910UL, "N", FD_PACK_IB_TYPE_NONE )>=0 );
  FD_TEST( m[ BE_KEPT ]==1UL );
  FD_TEST( !sched( pack, 0UL, CLIENT, 0 ) && !sched( pack, 0UL, CLIENT, 1 ) );
  fd_pack_set_yucacl_owned( pack, 0 );
  FD_TEST( sched( pack, 0UL, STOCK, 0 )==1UL && sig_id( out )==910UL && m[ BE_HANDBACK ]==1UL );
  fd_pack_microblock_complete( pack, 0UL );

  /* One the builder found pending when it took the block, had the
     takeover not deleted it */
  FD_TEST( insert_be( pack, 920UL, "O", FD_PACK_IB_TYPE_NONE )>=0 );
  fd_pack_set_yucacl_owned( pack, 1 );
  FD_TEST( !sched( pack, 0UL, CLIENT, 0 ) && fd_pack_avail_txn_cnt( pack )==1UL );
  fd_pack_set_yucacl_owned( pack, 0 );
  FD_TEST( sched( pack, 0UL, STOCK, 0 )==1UL && sig_id( out )==920UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( !fd_pack_avail_txn_cnt( pack ) );
  ins_arrival = 0L;
}

/* The bundle cap while the builder owns the block: a kept bundle at the
   cap is refused as stock refuses it; a batch takes the room of the
   newest kept ones, never of another batch */

static void
test_keep_cap( void ) {
  fd_pack_t * pack = new_pack();
  ulong const * m = fd_pack_yucacl_be_bundle_metrics( pack );
  fd_txn_p_t txnp[1];
  fd_pack_set_yucacl_owned( pack, 1 );
  ulong k;
  for( k=0UL; k<DEPTH/2UL; k++ ) FD_TEST( insert_be( pack, 1000UL+k, "M", FD_PACK_IB_TYPE_NONE )>=0 );
  FD_TEST( insert_be( pack, 1000UL+k, "M", FD_PACK_IB_TYPE_NONE )==FD_PACK_INSERT_REJECT_PRIORITY );
  FD_TEST( m[ BE_KEPT ]==DEPTH/2UL );

  static char const * w3[3] = { "A", "B", "C" };
  fd_txn_e_t * _bundle[ 3 ];
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, 3UL );
  for( ulong j=0UL; j<3UL; j++ ) {
    make_txn( bundle[ j ]->txnp, 10UL+j, 10000U, 1.0, w3[ j ], "" );
    bundle[ j ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_YUCA;
    bundle[ j ]->yucacl = (fd_txn_yucacl_t){ .seq_id = 1U, .batch_idx = (uchar)j, .revert_on_error = 1 };
  }
  ulong deleted;
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 3UL, 1UL, FD_PACK_IB_TYPE_NONE, NULL, &deleted )>=0 );
  FD_TEST( deleted==3UL && m[ BE_EVICTED ]==3UL && fd_pack_avail_txn_cnt( pack )==DEPTH/2UL && !fd_pack_bundle_evicted_cnt( pack ) );
  FD_TEST( !fd_pack_delete_transaction( pack, sig_of( 1000UL+DEPTH/2UL-1UL, txnp ) ) ); /* the newest went */
  FD_TEST(  fd_pack_delete_transaction( pack, sig_of( 1000UL,               txnp ) )==1UL );

  /* Only batches left: the cap holds */
  pack = new_pack();
  m = fd_pack_yucacl_be_bundle_metrics( pack );
  fd_pack_set_yucacl_owned( pack, 1 );
  static char const * w[1] = { "A" };
  for( k=0UL; k<DEPTH/2UL; k++ ) FD_TEST( insert_batch( pack, (uint)k, 0, 1UL, 1, 10UL+k, w )>=0 );
  FD_TEST( insert_batch( pack, (uint)k, 0, 1UL, 1, 10UL+k, w )==FD_PACK_INSERT_REJECT_PRIORITY );
  FD_TEST( !m[ BE_EVICTED ] );
}

/* Both bands past their ordinals while the builder owns the block, the
   kept bundles never all gone: batches in order ahead of them, kept
   ones in order, also once stock */

static void
test_keep_rebase( void ) {
  fd_pack_t * pack = new_pack();
  fd_pack_set_yucacl_owned( pack, 1 );
  fd_txn_p_t txnp[1];
  static char const * w[2][1] = { {"A"}, {"B"} };

  /* The batches' band: a kept bundle every 4096 batches */
  ulong kept_id = 2000000UL;
  FD_TEST( insert_be( pack, kept_id++, "M", FD_PACK_IB_TYPE_NONE )>=0 );
  uint next_in = 0U, next_out = 0U;
  FD_TEST( insert_batch( pack, next_in, 0, 1UL, 1, next_in, w[ next_in&1U ] )>=0 ); next_in++;
  for( ulong k=0UL; k<FD_PACK_KEPT_BUNDLE_IDX0+1000UL; k++ ) {
    fd_pack_microblock_complete( pack, 0UL );
    ulong cnt = sched( pack, 0UL, CLIENT, 1 );
    if( FD_UNLIKELY( cnt!=1UL || out[ 0 ].yucacl.seq_id!=next_out ) ) FD_LOG_ERR(( "at %lu: %lu scheduled, seq_id %u, expected %u", k, cnt, out[ 0 ].yucacl.seq_id, next_out ));
    next_out++;
    FD_TEST( insert_batch( pack, next_in, 0, 1UL, 1, next_in, w[ next_in&1U ] )>=0 );
    next_in++;
    if( !(k%4096UL) ) FD_TEST( insert_be( pack, kept_id++, "M", FD_PACK_IB_TYPE_NONE )>=0 );
    if( !(k%100UL) ) { fd_pack_microblock_complete( pack, 0UL ); fd_pack_end_block( pack ); }
  }

  /* The kept band: one kept bundle in, the oldest but one out */
  ulong oldest = 2000000UL+1UL;
  for( ulong k=0UL; k<313721UL-FD_PACK_KEPT_BUNDLE_IDX0+1000UL; k++ ) { /* past fd_pack.c's BUNDLE_N */
    FD_TEST( insert_be( pack, kept_id++, "M", FD_PACK_IB_TYPE_NONE )>=0 );
    FD_TEST( fd_pack_delete_transaction( pack, sig_of( oldest++, txnp ) )==1UL );
  }
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( sched( pack, 0UL, CLIENT, 1 )==1UL && out[ 0 ].yucacl.seq_id==next_out );
  fd_pack_microblock_complete( pack, 0UL );
  ulong hint;
  FD_TEST( !fd_pack_peek_bundle_candidate( pack, 1, &hint ) );

  /* Stock: the kept ones in the order they came, then a new one */
  fd_pack_set_yucacl_owned( pack, 0 );
  FD_TEST( insert_be( pack, 1UL, "N", FD_PACK_IB_TYPE_NONE )>=0 );
  fd_pack_set_initializer_bundles_ready( pack );
  ulong expect[ 4 ] = { 2000000UL, oldest, kept_id-1UL, 1UL };
  ulong pending = fd_pack_avail_txn_cnt( pack );
  FD_TEST( pending==kept_id-oldest+2UL );
  ulong prev = 0UL;
  for( ulong i=0UL; i<pending; i++ ) {
    FD_TEST( sched( pack, 0UL, STOCK, 0 )==1UL );
    ulong id = sig_id( out );
    if( i==0UL         ) FD_TEST( id==expect[ 0 ] );
    if( i==1UL         ) FD_TEST( id==expect[ 1 ] );
    if( i==pending-2UL ) FD_TEST( id==expect[ 2 ] );
    if( i==pending-1UL ) FD_TEST( id==expect[ 3 ] );
    if( i && i<pending-1UL ) FD_TEST( id>prev );
    prev = id;
    fd_pack_microblock_complete( pack, 0UL );
  }
}

/* The pack tile in client mode */

#define T_LINK_DEPTH (256UL)
#define T_OUT_YUCACL (0UL)
#define T_OUT_POH    (1UL)
#define T_OUT_EXECLE (2UL) /* and 3 */
#define T_OUT_SLOT   (4UL)
#define T_OUT_EXECLE2 (5UL) /* a third execle (t_third_execle) */
#define T_OUT_CNT    (6UL)
#define T_IN_RESOLV  (0UL)
#define T_IN_REPLAY  (1UL)
#define T_IN_EXEC    (2UL)
#define T_SLOT_BH    (100UL) /* the block height of every blockhash */

typedef struct {
  void *           mcache_mem;
  fd_frag_meta_t * mcache;
  uchar *          base;
  uchar *          dcache;
  ulong            rx;
} tlink_t;

static tlink_t           tl[ T_OUT_CNT ];
static fd_frag_meta_t *  t_mcaches[ T_OUT_CNT ];
static ulong             t_seqs    [ T_OUT_CNT ];
static ulong             t_depths  [ T_OUT_CNT ];
static ulong             t_cr_avail[ T_OUT_CNT ];
static int               t_reliable[ T_OUT_CNT ];
static ulong             t_min_cr_avail;
static fd_stem_context_t tstem[1];

static fd_pack_ctx_t *   tctx;
static void *            t_scratch;
static ulong             t_status;
static ulong             t_gen;
static ulong             t_execle_current[ 3 ];
static ulong             t_yucacl_cons; /* the yucacl tile's fseq of pack_yucacl: what the test read */
static uchar             t_in_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));

static fd_pack_out_ctx_t
tlink_new( ulong idx,
           ulong mtu ) {
  tlink_t * l = &tl[ idx ];
  free( l->mcache_mem );
  free( l->base );
  l->mcache_mem = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( T_LINK_DEPTH, 0UL ) );
  l->mcache     = fd_mcache_join( fd_mcache_new( l->mcache_mem, T_LINK_DEPTH, 0UL, 0UL ) );
  FD_TEST( l->mcache );
  ulong data_sz = fd_dcache_req_data_sz( mtu, T_LINK_DEPTH, 1UL, 1 );
  l->base   = aligned_alloc( fd_dcache_align(), fd_ulong_align_up( fd_dcache_footprint( data_sz, 0UL ), fd_dcache_align() ) );
  l->dcache = fd_dcache_join( fd_dcache_new( l->base, data_sz, 0UL ) );
  FD_TEST( l->dcache );
  l->rx = 0UL;
  t_mcaches[ idx ] = l->mcache;
  t_seqs   [ idx ] = 0UL;
  t_depths [ idx ] = T_LINK_DEPTH;
  t_cr_avail[ idx ] = ULONG_MAX;
  ulong chunk0 = fd_dcache_compact_chunk0( l->base, l->dcache );
  return (fd_pack_out_ctx_t){ .mem = (fd_wksp_t *)l->base, .chunk0 = chunk0, .chunk = chunk0,
                              .wmark = fd_dcache_compact_wmark( l->base, l->dcache, mtu ), .out_idx = idx };
}

/* tlink_next returns the next frag on out link idx (*sig, *sz), NULL if
   none */

static void const *
tlink_next( ulong   idx,
            ulong * sig,
            ulong * sz ) {
  tlink_t * l = &tl[ idx ];
  if( l->rx==t_seqs[ idx ] ) return NULL;
  fd_frag_meta_t const * meta = l->mcache + fd_mcache_line_idx( l->rx, T_LINK_DEPTH );
  FD_TEST( meta->seq==l->rx );
  l->rx++;
  if( idx==T_OUT_YUCACL ) t_yucacl_cons = l->rx;
  if( sig ) *sig = meta->sig;
  if( sz  ) *sz  = meta->sz;
  return fd_chunk_to_laddr_const( l->base, meta->chunk );
}

/* The batches pack answered since tile_new: none twice (the property
   test keeps its own record, t_answered_track 0) */

static uint  t_answered[ 64 ];
static ulong t_answered_cnt;
static int   t_answered_track;

/* t_result returns the next result pack published, skipping leader
   states, NULL if none */

static fd_yucacl_result_t const *
t_result( void ) {
  for(;;) {
    ulong sig, sz;
    void const * frag = tlink_next( T_OUT_YUCACL, &sig, &sz );
    if( !frag ) return NULL;
    if( FD_YUCACL_SIG_IS_RESULT( sig ) ) {
      FD_TEST( sz==sizeof(fd_yucacl_result_t) );
      fd_yucacl_result_t const * res = frag;
      FD_TEST( sig==FD_YUCACL_RESULT_SIG( res->scheduler_gen, res->ord, res->execution_success ) );
      if( !t_answered_track ) return res;
      for( ulong i=0UL; i<t_answered_cnt; i++ ) FD_TEST( t_answered[ i ]!=res->seq_id );
      FD_TEST( t_answered_cnt<64UL );
      t_answered[ t_answered_cnt++ ] = res->seq_id;
      return res;
    }
    FD_TEST( sig==FD_YUCACL_PACK_SIG_LEADER_STATE );
  }
}

/* t_microblock returns the next microblock on execle i's link, its
   transaction count in *cnt, NULL if none */

static fd_txn_e_t const *
t_microblock( ulong   i,
              ulong * cnt ) {
  ulong sz;
  fd_txn_e_t const * mb = tlink_next( i<2UL ? T_OUT_EXECLE+i : T_OUT_EXECLE2, NULL, &sz );
  if( mb ) *cnt = (sz-sizeof(fd_microblock_execle_trailer_t))/sizeof(fd_txn_e_t);
  return mb;
}

static void
t_execle_done( ulong i ) {
  t_execle_current[ i ] = tctx->execle_expect[ i ];
}

static void
tile_new( void ) {
  free( tctx );
  tctx = aligned_alloc( alignof(fd_pack_ctx_t), fd_ulong_align_up( sizeof(fd_pack_ctx_t), alignof(fd_pack_ctx_t) ) );
  FD_TEST( tctx );
  memset( tctx, 0, sizeof(fd_pack_ctx_t) );
  fd_pack_ctx_t * ctx = tctx;

  ctx->pack                     = new_pack();
  ctx->rng                      = _rng;
  ctx->strategy                 = FD_PACK_STRATEGY_PERF;
  ctx->max_pending_transactions = DEPTH;
  ctx->leader_slot              = ULONG_MAX;
  ctx->max_shreds_per_block     = ULONG_MAX;
  ctx->execle_cnt               = 2UL;
  ctx->execle_idle_bitset       = 3UL;
  ctx->metric_state_begin       = fd_tickcount();
  fd_clock_tile_init( ctx->clock );
  for( ulong i=0UL; i<2UL; i++ ) {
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

  /* What pack_tile_yucacl_init sets up with the yucacl tile */
  fd_topo_tile_t tile = { .pack = { .yucacl_enabled = 1, .max_pending_transactions = DEPTH } };
  ulong footprint = pack_tile_yucacl_scratch_footprint( 0UL, &tile );
  free( t_scratch );
  t_scratch = aligned_alloc( 4096UL, fd_ulong_align_up( footprint, 4096UL ) );
  FD_TEST( t_scratch && pack_tile_yucacl_scratch_new( ctx, &tile, (ulong)t_scratch, 1UL )<=footprint );
  FD_TEST( ctx->yucacl_work_max==DEPTH );
  ctx->yucacl_out               = tlink_new( T_OUT_YUCACL, fd_ulong_max( sizeof(fd_yucacl_leader_state_t), sizeof(fd_yucacl_result_t) ) );
  ctx->yucacl_slot_out          = tlink_new( T_OUT_SLOT, sizeof(fd_yucacl_slot_t) );
  ctx->yucacl_last_leader_state = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX };
  t_status                      = 0UL;
  t_gen                         = 0UL;
  ctx->yucacl_status            = &t_status;
  ctx->yucacl_gen               = &t_gen;
  t_yucacl_cons                 = 0UL;
  ctx->yucacl_out_cons          = &t_yucacl_cons;
  ctx->yucacl_evicted_cnt       = fd_pack_bundle_evicted_cnt( ctx->pack );
  ctx->yucacl_crank_ok_seq      = ULONG_MAX;
  pack_tile_yucacl_metrics_init( ctx );

  memset( out, 0, sizeof(out) );
  t_answered_cnt   = 0UL;
  t_answered_track = 1;
  t_min_cr_avail   = ULONG_MAX;
  for( ulong i=0UL; i<T_OUT_CNT; i++ ) t_reliable[ i ] = 0;
  *tstem = (fd_stem_context_t){ .mcaches = t_mcaches, .seqs = t_seqs, .depths = t_depths, .cr_avail = t_cr_avail,
                                .min_cr_avail = &t_min_cr_avail, .out_reliable = t_reliable };
}

static void
t_frag( ulong        in_idx,
        ulong        sig,
        void const * data,
        ulong        sz ) {
  if( data!=t_in_buf ) fd_memcpy( t_in_buf, data, sz );
  tctx->in[ in_idx ] = (fd_pack_in_ctx_t){ .mem = (fd_wksp_t *)t_in_buf, .chunk0 = 0UL, .wmark = 1UL<<20 };
  during_frag( tctx, in_idx, 0UL, sig, 0UL, sz, 0UL );
  after_frag( tctx, in_idx, 0UL, sig, sz, 0UL, 0UL, tstem );
}

/* t_third_execle gives the tile of tile_new a third execle */

static void
t_third_execle( void ) {
  t_execle_current[ 2 ]     = ULONG_MAX;
  tctx->execle_current[ 2 ] = &t_execle_current[ 2 ];
  tctx->execle_out[ 2 ]     = tlink_new( T_OUT_EXECLE2, MAX_MICROBLOCK_SZ );
  tctx->execle_cnt          = 3UL;
  tctx->execle_idle_bitset  = 7UL;
}

/* t_credit is one turn of the stem loop's credit part */

static void
t_credit( void ) {
  int charge_busy = 0;
  int poll_in     = 1;
  tctx->skip_cnt = 0L;
  before_credit( tctx, tstem, &charge_busy );
  after_credit( tctx, tstem, &poll_in, &charge_busy );
}

static fd_txn_m_t *
t_txnm( fd_txn_p_t const * txnp,
        uchar              source_tpu ) {
  fd_txn_m_t * m = (fd_txn_m_t *)t_in_buf;
  memset( m, 0, sizeof(fd_txn_m_t) );
  m->payload_sz = txnp->payload_sz;
  m->source_tpu = source_tpu;
  fd_memcpy( fd_txn_m_payload( m ), txnp->payload, txnp->payload_sz );
  fd_txn_t const * t = TXN( txnp );
  m->txn_t_sz = (ushort)fd_txn_footprint( t->instr_cnt, t->addr_table_lookup_cnt );
  fd_memcpy( fd_txn_m_txn_t( m ), t, m->txn_t_sz );
  return m;
}

static void
t_send_txnm( fd_txn_m_t * m ) {
  t_frag( T_IN_RESOLV, T_SLOT_BH, m, fd_txn_m_realized_footprint( m, 1, 0 ) );
}

static void
t_local_from( ulong        id,
              char const * writes,
              uchar        source_tpu ) {
  fd_txn_p_t txnp[1];
  make_txn( txnp, id, 10000U, 5.0, writes, "" );
  t_send_txnm( t_txnm( txnp, source_tpu ) );
}

static void
t_local( ulong        id,
         char const * writes ) {
  t_local_from( id, writes, FD_TXN_M_TPU_SOURCE_QUIC );
}

/* t_local_held is the local transactions held from every source,
   t_local_src those of a source (a FD_TXN_M_TPU_SOURCE_*, 0 other),
   whenever they came */

static ulong t_local_src( ulong src ) { return tctx->yucacl_local_held[ 3UL*src ]+tctx->yucacl_local_held[ 3UL*src+1UL ]+tctx->yucacl_local_held[ 3UL*src+2UL ]; }

static ulong
t_local_held( void ) {
  ulong cnt = 0UL;
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_LOCAL_HELD_CNT; i++ ) cnt += tctx->yucacl_local_held[ i ];
  return cnt;
}

static void
t_vote( ulong id ) {
  fd_txn_p_t txnp[1];
  make_vote( txnp, id );
  t_send_txnm( t_txnm( txnp, FD_TXN_M_TPU_SOURCE_GOSSIP ) );
}

/* t_be_member sends member idx of the Block Engine bundle bundle_id of
   cnt transactions */

static void
t_be_member( ulong        bundle_id,
             ulong        cnt,
             ulong        idx,
             ulong        id,
             char const * writes ) {
  fd_txn_p_t txnp[1];
  make_txn( txnp, id, 10000U, 5.0, writes, "" );
  fd_txn_m_t * m = t_txnm( txnp, FD_TXN_M_TPU_SOURCE_BUNDLE );
  m->block_engine.bundle_id      = bundle_id;
  m->block_engine.bundle_txn_cnt = idx ? 0UL : cnt;
  t_send_txnm( m );
}

static char const * const p_acct[ 8 ] = { "A", "B", "C", "D", "E", "F", "G", "H" };

static void
t_be_bundle( ulong        bundle_id,
             ulong        id,
             char const * writes ) {
  t_be_member( bundle_id, 1UL, 0UL, id, writes );
}

/* t_member sends member idx of batch seq_id of the builder session
   sgen, handed over in ownership generation ogen, for slot, its message
   having arrived at the yucacl tile at t_rx_ns */

static long t_rx_ns;
static uint t_compute = 10000U; /* the CUs each member requests */

static void
t_member( uint         seq_id,
          ushort       sgen,
          ushort       ogen,
          ulong        slot,
          uchar        idx,
          uchar        cnt,
          int          atomic,
          ulong        id,
          char const * writes,
          int          preprocess_failed ) {
  fd_txn_p_t txnp[1];
  make_txn( txnp, id, t_compute, 1.0, writes, "" );
  fd_txn_m_t * m = t_txnm( txnp, FD_TXN_M_TPU_SOURCE_YUCA );
  m->first_seen_nanos = t_rx_ns;
  m->yucacl = (fd_txn_m_yucacl_t){
    .bundle_id         = atomic ? (ulong)seq_id+1UL : 0UL,
    .bundle_txn_cnt    = atomic && !idx ? (ulong)cnt : 0UL,
    .max_schedule_slot = slot,
    .seq_id            = seq_id,
    .scheduler_gen     = sgen,
    .ownership_gen     = ogen,
    .txn_cnt           = cnt,
    .batch_idx         = idx,
    .revert_on_error   = (uchar)!!atomic,
    .preprocess_failed = (uchar)!!preprocess_failed
  };
  t_send_txnm( m );
}

/* t_batch sends a whole batch, member j of signer id0+j writing writes[j] */

static void
t_batch( uint                 seq_id,
         ushort               ogen,
         ulong                slot,
         uchar                cnt,
         int                  atomic,
         ulong                id0,
         char const * const * writes ) {
  for( uchar j=0; j<cnt; j++ ) t_member( seq_id, 5, ogen, slot, j, cnt, atomic, id0+j, writes[ j ], 0 );
}

/* t_become_leader_on opens leader slot on parent (ULONG_MAX: none
   named) */

static void
t_become_leader_on( ulong slot,
                    ulong parent ) {
  fd_became_leader_t bl = {0};
  long now = fd_log_wallclock();
  bl.slot                                     = slot;
  bl.has_parent                               = parent!=ULONG_MAX;
  bl.parent_slot                              = bl.has_parent ? parent : 0UL;
  bl.slot_start_ns                            = now;
  bl.slot_end_ns                              = now+(long)60e9; /* the test ends a slot itself */
  bl.block_height                             = T_SLOT_BH;
  bl.max_microblocks_in_slot                  = 10000UL;
  bl.ticks_per_slot                           = 64UL;
  bl.tick_duration_ns                         = 6250000UL;
  bl.hashcnt_per_tick                         = 2UL;
  bl.limits.slot_max_cost                     = 48000000UL;
  bl.limits.slot_max_write_cost_per_acct      = 12000000UL;
  bl.limits.slot_max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK;
  bl.limits.slot_max_data_shreds              = 32768UL;
  bl.bundle->config->discriminator            = 0x82ccfa1ee0aa0c9bUL; /* as pack's own init */
  bl.bundle->config->tip_receiver->b[1]       = 1;
  bl.bundle->config->block_builder->b[2]      = 1;
  memset( bl.bundle->tip_receiver_owner, 0x33, 32UL );
  t_frag( T_IN_REPLAY, REPLAY_SIG_BECAME_LEADER, &bl, sizeof(bl) );
  FD_TEST( tctx->leader_slot==slot );
}

static void t_become_leader( ulong slot ) { t_become_leader_on( slot, ULONG_MAX ); }

/* t_own: the yucacl tile gives the block to the builder in generation
   gen once pack acknowledged it (fd_yucacl_block_own), and pack's next
   credit takes it: at once between leader slots, at the end of the slot
   under way if it packs one of its own */

static void
t_own( ushort gen ) {
  t_gen = ((ulong)gen<<1)|1UL;
  t_credit();
  FD_TEST( t_gen==((ulong)gen<<1) && tctx->yucacl_ownership_gen==gen );
  t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE;
  t_credit();
}

static void
t_executed( ulong id,
            int   landed ) {
  fd_txn_p_t txnp[1];
  make_txn( txnp, id, 10000U, 1.0, "", "" );
  t_frag( T_IN_EXEC, landed ? FD_YUCACL_EXECUTED_TXN_LANDED : FD_YUCACL_EXECUTED_TXN_UNLANDED, txnp->payload+1UL, 64UL );
}

static ulong t_dropped( ulong i ) { return tctx->yucacl_dropped[ i ]; }

/* t_next_leader is replay's next leader message: slot, and this
   validator's next leader slot next.  t_lead_cnt is the lead samples,
   t_lead_last the last one (by the sum: the samples come one at a
   time) and t_lead_in its bucket's count. */

static void
t_next_leader( ulong slot,
               ulong next ) {
  fd_replay_next_leader_t nl = { .slot = slot, .next_leader_slot = next };
  t_frag( T_IN_REPLAY, REPLAY_SIG_NEXT_LEADER, &nl, sizeof(nl) );
  FD_TEST( tctx->yucacl_next_leader_reset_slot==slot && tctx->yucacl_next_leader_slot==next );
}

static ulong t_lead_sum;

static ulong
t_lead_cnt( void ) {
  ulong cnt = 0UL;
  for( ulong b=0UL; b<FD_HISTF_BUCKET_CNT; b++ ) cnt += fd_histf_cnt( tctx->yucacl_local_lead, b );
  return cnt;
}

static ulong
t_lead_last( void ) {
  ulong last = fd_histf_sum( tctx->yucacl_local_lead )-t_lead_sum;
  t_lead_sum = fd_histf_sum( tctx->yucacl_local_lead );
  return last;
}

static ulong
t_lead_in( ulong v ) {
  for( ulong b=0UL; b<FD_HISTF_BUCKET_CNT; b++ ) {
    if( v>=fd_histf_left( tctx->yucacl_local_lead, b ) && v<fd_histf_right( tctx->yucacl_local_lead, b ) ) return fd_histf_cnt( tctx->yucacl_local_lead, b );
  }
  return 0UL;
}

/* When the local transactions held came, against this validator's
   leader windows by replay's slot, its next leader slot and the leader
   slots pack opened; and the lead of those outside the window, QUIC and
   Block Engine only, at most FD_YUCACL_FWD_LEAD_SLOTS */

static void
test_tile_local_phase( void ) {
#define LH( v ) tctx->yucacl_local_held[ FD_METRICS_ENUM_YUCACL_LOCAL_HELD_V_##v##_IDX ]
  tile_new();
  t_lead_sum = 0UL;
  t_own( 1 );
  long const slot = PACK_YUCACL_LEAD_SLOT_NS;
  long const cap  = (long)FD_YUCACL_FWD_LEAD_SLOTS*slot;

  /* No next leader slot known: after, no lead */
  t_local_from( 1UL, "A", FD_TXN_M_TPU_SOURCE_BUNDLE );
  FD_TEST( LH( BLOCK_ENGINE_AFTER )==1UL && t_local_held()==1UL && !t_lead_cnt() );

  /* 21 slots ahead: after, its lead at the cap */
  t_next_leader( 79UL, 100UL );
  t_local_from( 2UL, "A", FD_TXN_M_TPU_SOURCE_BUNDLE );
  FD_TEST( LH( BLOCK_ENGINE_AFTER )==2UL && t_lead_cnt()==1UL );
  ulong lead = t_lead_last();
  FD_TEST( lead<=(ulong)cap && lead>(ulong)( cap-slot ) );

  /* 20 slots ahead: before, opening in 19 slots.  A UDP one has no
     lead. */
  t_next_leader( 80UL, 100UL );
  ulong in_bucket = t_lead_in( (ulong)( 19L*slot )-1UL );
  t_local_from( 3UL, "A", FD_TXN_M_TPU_SOURCE_BUNDLE );
  FD_TEST( LH( BLOCK_ENGINE_BEFORE )==1UL && t_lead_cnt()==2UL );
  lead = t_lead_last();
  FD_TEST( lead<=(ulong)( 19L*slot ) && lead>(ulong)( 18L*slot ) && t_lead_in( lead )==in_bucket+1UL );
  t_local_from( 4UL, "A", FD_TXN_M_TPU_SOURCE_UDP );
  FD_TEST( LH( UDP_BEFORE )==1UL && t_lead_cnt()==2UL );

  /* The slot before: before, opening now */
  t_next_leader( 99UL, 100UL );
  t_local_from( 5UL, "A", FD_TXN_M_TPU_SOURCE_QUIC );
  FD_TEST( LH( QUIC_BEFORE )==1UL && t_lead_cnt()==3UL && t_lead_last()<(ulong)slot && fd_histf_cnt( tctx->yucacl_local_lead, 0UL )==1UL );

  /* In the window: while pack packs a slot, and between its slots,
     replay's message naming the slot ended or the next one; no lead */
  t_become_leader( 100UL );
  t_local_from( 6UL, "A", FD_TXN_M_TPU_SOURCE_QUIC );
  FD_TEST( LH( QUIC_IN_WINDOW )==1UL );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit();
  FD_TEST( tctx->leader_slot==ULONG_MAX && tctx->yucacl_last_finished_slot==100UL );
  t_local_from( 7UL, "A", FD_TXN_M_TPU_SOURCE_BUNDLE );
  t_next_leader( 100UL, 101UL );
  t_local_from( 8UL, "A", FD_TXN_M_TPU_SOURCE_GOSSIP );
  FD_TEST( LH( BLOCK_ENGINE_IN_WINDOW )==1UL && LH( GOSSIP_IN_WINDOW )==1UL && t_lead_cnt()==3UL );

  /* The window's last slot ended: after, though replay still names it,
     until it names the next window */
  t_become_leader( 103UL );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit();
  t_next_leader( 102UL, 103UL );
  t_local_from( 9UL, "A", FD_TXN_M_TPU_SOURCE_QUIC );
  FD_TEST( LH( QUIC_AFTER )==1UL && t_lead_cnt()==3UL ); /* a slot pack opened has no lead */
  t_next_leader( 103UL, 200UL );
  t_local_from( 10UL, "A", FD_TXN_M_TPU_SOURCE_QUIC );
  FD_TEST( LH( QUIC_AFTER )==2UL && t_lead_cnt()==4UL );
  lead = t_lead_last();
  FD_TEST( lead<=(ulong)cap && lead>(ulong)( cap-slot ) );
  t_next_leader( 103UL, ULONG_MAX );
  t_local_from( 11UL, "A", FD_TXN_M_TPU_SOURCE_QUIC );
  FD_TEST( LH( QUIC_AFTER )==3UL && t_lead_cnt()==4UL );
  t_next_leader( 180UL, 200UL );
  t_local_from( 12UL, "A", FD_TXN_M_TPU_SOURCE_QUIC );
  FD_TEST( LH( QUIC_BEFORE )==2UL && t_lead_cnt()==5UL );

  /* Stock pack counts nothing */
  t_status = 0UL;
  t_credit();
  FD_TEST( !tctx->yucacl_override );
  t_local_from( 13UL, "A", FD_TXN_M_TPU_SOURCE_QUIC );
  FD_TEST( t_local_held()==12UL && t_lead_cnt()==5UL );
#undef LH
}

/* Local traffic while the builder builds the block: local
   transactions, votes among them, are counted by source and kept in
   pack unscheduled; the Block Engine bundle pending when the
   builder takes the block is deleted, one that comes while it builds is
   kept for later; stock pack takes it all */

static ulong t_be( ulong i ) { return fd_pack_yucacl_be_bundle_metrics( tctx->pack )[ i ]; }

static void
test_tile_local_traffic( void ) {
  tile_new();

  t_local( 900UL, "L" );
  t_be_bundle( 77UL, 901UL, "M" );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==2UL );
  FD_TEST( !t_local_held() );

  /* The takeover deletes the pending Block Engine bundle */
  t_own( 1 );
  FD_TEST( tctx->yucacl_override && t_be( FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_DELETED_AT_TAKEOVER_IDX )==1UL );
  t_local( 902UL, "N" );
  t_vote( 0UL );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==3UL ); /* 900, 902 and the vote */
  FD_TEST( t_local_held()==2UL ); /* 902 and the vote, each counted by its source */
  FD_TEST( t_local_src( FD_TXN_M_TPU_SOURCE_QUIC   )==1UL );
  FD_TEST( t_local_src( FD_TXN_M_TPU_SOURCE_GOSSIP )==1UL );
  /* A Block Engine packet (no bundle id), a UDP one, this validator's
     own send, and a source pack does not know */
  t_local_from( 904UL, "N", FD_TXN_M_TPU_SOURCE_BUNDLE );
  t_local_from( 905UL, "N", FD_TXN_M_TPU_SOURCE_BUNDLE );
  t_local_from( 906UL, "N", FD_TXN_M_TPU_SOURCE_UDP    );
  t_local_from( 907UL, "N", FD_TXN_M_TPU_SOURCE_TXSEND );
  t_local_from( 908UL, "N", 200UL                      );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==8UL );
  FD_TEST( t_local_src( FD_TXN_M_TPU_SOURCE_BUNDLE )==2UL );
  FD_TEST( t_local_src( FD_TXN_M_TPU_SOURCE_UDP    )==1UL );
  FD_TEST( t_local_src( FD_TXN_M_TPU_SOURCE_TXSEND )==1UL );
  FD_TEST( t_local_src( 0UL                        )==1UL );
  FD_TEST( t_local_held()==7UL );

  /* Leader in client mode: not what was pending before */
  t_become_leader( 10UL );
  t_credit();
  ulong cnt;
  fd_txn_e_t const * mb = t_microblock( 0UL, &cnt );
  FD_TEST( !mb );
  t_be_bundle( 78UL, 903UL, "O" );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==9UL && t_be( FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_KEPT_IDX )==1UL );
  fd_pack_set_initializer_bundles_ready( tctx->pack );
  for( ulong k=0UL; k<4UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );

  /* The block back with pack: the pending local work goes, at once,
     the transactions kept while the builder built included, and the
     kept bundle */
  t_status = 0UL;
  ulong got = 0UL;
  for( ulong k=0UL; k<16UL; k++ ) {
    t_credit();
    for( ulong i=0UL; i<2UL; i++ ) while( (mb = t_microblock( i, &cnt )) ) for( ulong j=0UL; j<cnt; j++ ) got |= 1UL<<fd_ulong_min( sig_id( mb+j )-900UL, 63UL );
    t_execle_done( 0UL ); t_execle_done( 1UL );
  }
  FD_TEST( ( got & 0x1FDUL )==0x1FDUL ); /* 900, 902 to 908 */
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==0UL );
  FD_TEST( t_be( FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_SCHEDULED_AFTER_HANDBACK_IDX )==1UL );
}

/* The Block Engine bundles through the tile around the builder's
   ownership: one being assembled when the builder takes the block is
   kept once whole, its members and a batch's interleaved (both come
   through verify:0) lose neither; one that comes after the yucacl tile
   gave the block to the builder but before pack saw it is deleted with
   the others at the takeover; the kept ones stay through slot ends, new
   leader slots and a new builder, are dropped when the builder lands
   one, and go as stock, in order, once the block comes back mid-slot */

static void
test_tile_be_keep( void ) {
  tile_new();
  static char const * w_ab[2] = { "A", "B" };
  static char const * w_c [1] = { "C" };
  ulong cnt;
  fd_txn_e_t const * mb;

  t_be_bundle( 69UL, 799UL, "L" );
  t_be_member( 70UL, 3UL, 0UL, 800UL, "M" );
  t_be_member( 70UL, 3UL, 1UL, 801UL, "N" );
  t_own( 1 );
  t_credit();
  FD_TEST( tctx->yucacl_override && t_be( BE_TAKEOVER )==1UL && !fd_pack_avail_txn_cnt( tctx->pack ) );

  /* Interleaved, both ways */
  t_member( 1U, 5, 1, 10UL, 0, 2, 1, 10UL, w_ab[ 0 ], 0 );
  t_be_member( 70UL, 3UL, 2UL, 802UL, "O" );
  t_be_member( 72UL, 2UL, 0UL, 820UL, "P" );
  t_member( 1U, 5, 1, 10UL, 1, 2, 1, 11UL, w_ab[ 1 ], 0 );
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_c );
  t_be_member( 72UL, 2UL, 1UL, 821UL, "Q" );
  FD_TEST( t_be( BE_KEPT )==2UL && tctx->yucacl_work_cnt==2UL );
  FD_TEST( !tctx->yucacl_abandoned[ FD_METRICS_ENUM_YUCACL_ABANDON_V_NEW_BATCH_IDX ] && !t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_ABANDONED_IDX ) );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==8UL );

  /* Leader: the batches go, the kept bundles wait, through slot ends */
  t_become_leader( 10UL );
  for( ulong k=0UL; k<6UL; k++ ) { t_credit(); t_execle_done( 0UL ); t_execle_done( 1UL ); }
  ulong batches = 0UL;
  for( ulong i=0UL; i<2UL; i++ ) while( (mb = t_microblock( i, &cnt )) ) { FD_TEST( mb->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA ); batches++; }
  FD_TEST( batches==2UL && fd_pack_avail_txn_cnt( tctx->pack )==5UL );
  tctx->slot_end_ns = 0L;
  t_credit();
  FD_TEST( tctx->leader_slot==ULONG_MAX );
  for( ulong k=0UL; k<2UL; k++ ) t_credit();
  t_become_leader( 11UL );
  for( ulong k=0UL; k<4UL; k++ ) { t_credit(); t_execle_done( 0UL ); t_execle_done( 1UL ); }
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) && fd_pack_avail_txn_cnt( tctx->pack )==5UL );

  /* A new builder in a new generation, pack never out of client mode:
     nothing is deleted */
  t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING;
  t_gen    = (2UL<<1)|1UL;
  t_credit();
  t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE;
  t_credit();
  FD_TEST( t_be( BE_TAKEOVER )==1UL && fd_pack_avail_txn_cnt( tctx->pack )==5UL );

  /* The builder lands one: pack deletes the copy */
  t_be_bundle( 73UL, 830UL, "R" );
  FD_TEST( t_be( BE_KEPT )==3UL && fd_pack_avail_txn_cnt( tctx->pack )==6UL );
  t_executed( 830UL, 1 );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==5UL );

  /* The block back in the middle of the slot: the kept ones, in order */
  t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING;
  t_gen    = (3UL<<1)|1UL;
  t_credit();
  t_status = 0UL;
  t_credit();
  FD_TEST( !tctx->yucacl_override );
  fd_pack_set_initializer_bundles_ready( tctx->pack );
  ulong order[ 2 ]; ulong order_cnt = 0UL;
  for( ulong k=0UL; k<6UL; k++ ) {
    t_credit();
    for( ulong i=0UL; i<2UL; i++ ) while( (mb = t_microblock( i, &cnt )) ) {
      FD_TEST( order_cnt<2UL );
      order[ order_cnt++ ] = sig_id( mb );
      FD_TEST( cnt==( sig_id( mb )==800UL ? 3UL : 2UL ) );
    }
    t_execle_done( 0UL ); t_execle_done( 1UL );
  }
  FD_TEST( order_cnt==2UL && order[ 0 ]==800UL && order[ 1 ]==820UL );
  FD_TEST( t_be( BE_HANDBACK )==2UL && !fd_pack_avail_txn_cnt( tctx->pack ) );

  /* After the slot, the yucacl tile gives the block to the builder, and
     a bundle comes before pack's next credit sees it: as pending at the
     takeover */
  tctx->slot_end_ns = 0L;
  t_credit();
  FD_TEST( tctx->leader_slot==ULONG_MAX );
  t_gen = (4UL<<1)|1UL;
  t_credit();
  t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE;
  t_be_bundle( 74UL, 840UL, "S" );
  FD_TEST( t_be( BE_KEPT )==3UL && fd_pack_avail_txn_cnt( tctx->pack )==1UL );
  t_credit();
  FD_TEST( tctx->yucacl_override && t_be( BE_TAKEOVER )==2UL && !fd_pack_avail_txn_cnt( tctx->pack ) );
}

/* Pack full, a Block Engine bundle and a batch both half assembled
   (each holds its members' pool elements until it completes), and a
   local vote in between, which takes the pool's one element for a
   transaction between init and fini: the pool's room for use between
   init and fini is for exactly that */

static void
test_tile_pool_full( void ) {
  tile_new();
  for( ulong k=0UL; k<DEPTH; k++ ) t_local( 5000UL+k, p_acct[ k%8UL ] );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==DEPTH );
  for( ulong j=0UL; j<4UL; j++ ) t_be_member( 90UL, 5UL, j, 900UL+j, "M" );
  t_own( 1 );
  t_credit();
  for( uchar j=0; j<4; j++ ) t_member( 1U, 5, 1, 10UL, j, 5, 1, 10UL+j, p_acct[ j ], 0 );
  t_vote( 0UL );
  t_member( 1U, 5, 1, 10UL, 4, 5, 1, 14UL, "E", 0 );
  t_be_member( 90UL, 5UL, 4UL, 904UL, "M" );
  FD_TEST( tctx->yucacl_work_cnt==1UL && t_be( BE_KEPT )==1UL );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )<=DEPTH );
}

/* t_reclaim_due makes the slot under way PACK_YUCACL_RECLAIM_NS old */

static void t_reclaim_due( void ) { tctx->yucacl_became_leader_ns = pack_tile_yucacl_now_ns( tctx )-PACK_YUCACL_RECLAIM_NS; }

static void
t_slot_end( void ) {
  t_execle_done( 0UL ); t_execle_done( 1UL );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit();
  FD_TEST( tctx->leader_slot==ULONG_MAX );
}

#define RC( v ) tctx->yucacl_reclaim[ FD_METRICS_ENUM_YUCACL_RECLAIM_V_##v##_IDX ]

/* No batch for a slot the builder owns by PACK_YUCACL_RECLAIM_NS after
   it opened: pack takes back the rest of the slot and of its leader
   window, packs it stock, the local transactions kept while the builder
   held the block included, says so in its leader state, and answers
   OUTSIDE_LEADER_SLOT every batch for those slots, pending or late.
   The next window opens the builder's again. */

static void
test_tile_reclaim( void ) {
  tile_new();
  t_own( 1 );
  t_local( 900UL, "L" );
  FD_TEST( t_local_held()==1UL && fd_pack_avail_txn_cnt( tctx->pack )==1UL );
  t_become_leader( 10UL );
  t_credit();
  FD_TEST( tctx->yucacl_override && tctx->yucacl_last_leader_state.slot==10UL && tctx->yucacl_last_leader_state.owned );
  ulong cnt;
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );

  t_reclaim_due();
  t_credit();
  FD_TEST( !tctx->yucacl_override && tctx->yucacl_reclaim_until==11UL && tctx->yucacl_min_slot==12UL );
  FD_TEST( RC( NO_BATCH )==1UL && !RC( WINDOW ) && !tctx->yucacl_takeover_deferred );
  FD_TEST( tctx->yucacl_last_leader_state.slot==10UL && !tctx->yucacl_last_leader_state.owned && tctx->yucacl_last_leader_state.ownership_gen==1 );
  for( ulong k=0UL; k<3UL; k++ ) t_credit();
  fd_txn_e_t const * mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==1UL && sig_id( mb )==900UL );

  /* A late batch for the slot, and one for the window's next: answered
     OUTSIDE_LEADER_SLOT, never run; one for the next window waits */
  static char const * w_a[1] = { "A" };
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  t_batch( 2U, 1, 11UL, 1, 1, 20UL, w_a );
  t_batch( 3U, 1, 12UL, 1, 1, 30UL, w_a );
  for( ulong k=0UL; k<3UL; k++ ) t_credit();
  fd_yucacl_result_t const * res;
  ulong outside = 0UL;
  while( (res = t_result()) ) {
    FD_TEST( res->seq_id<3U && res->scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
    outside |= 1UL<<res->seq_id;
  }
  FD_TEST( outside==6UL && tctx->yucacl_work_cnt==1UL );
  t_execle_done( 0UL ); t_execle_done( 1UL );
  for( ulong k=0UL; k<3UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );

  /* The window's next slot opens stock, counted; local traffic goes */
  t_slot_end();
  t_credit();
  FD_TEST( !tctx->yucacl_override );
  t_become_leader( 11UL );
  FD_TEST( !tctx->yucacl_override && RC( WINDOW )==1UL && RC( NO_BATCH )==1UL );
  FD_TEST( tctx->yucacl_last_leader_state.slot==11UL && !tctx->yucacl_last_leader_state.owned );
  t_local( 901UL, "M" );
  for( ulong k=0UL; k<3UL; k++ ) t_credit();
  ulong local = 0UL;
  for( ulong i=0UL; i<2UL; i++ ) while( (mb = t_microblock( i, &cnt )) ) { FD_TEST( mb->txnp->source_tpu!=FD_TXN_M_TPU_SOURCE_YUCA ); local += sig_id( mb )==901UL; }
  FD_TEST( local==1UL && !tctx->yucacl_takeover_deferred );

  /* The next window: the builder's from its first credit, its batch
     runs */
  t_slot_end();
  t_become_leader( 12UL );
  FD_TEST( tctx->yucacl_override && !tctx->yucacl_reclaim_until && RC( WINDOW )==1UL );
  for( ulong k=0UL; k<3UL; k++ ) t_credit();
  FD_TEST( tctx->yucacl_last_leader_state.slot==12UL && tctx->yucacl_last_leader_state.owned );
  mb = t_microblock( 0UL, &cnt ); if( !mb ) mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==3U && !tctx->yucacl_takeover_deferred );

  pack_tile_yucacl_metrics_write( tctx );
  FD_TEST( FD_MCNT_GET( PACK, YUCACL_RECLAIM_NO_BATCH )==1UL && FD_MCNT_GET( PACK, YUCACL_RECLAIM_WINDOW )==1UL );
}

/* A batch for the slot, before it opens or by PACK_YUCACL_RECLAIM_NS,
   keeps the slot the builder's however long it takes to run; so does a
   slot pack opened stock */

static void
test_tile_no_reclaim( void ) {
  static char const * w_a[1] = { "A" };
  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  t_reclaim_due();
  t_credit();
  FD_TEST( tctx->yucacl_override && !RC( NO_BATCH ) );

  tile_new();
  t_own( 1 );
  t_batch( 1U, 1, 12UL, 1, 1, 10UL, w_a ); /* before the slot opens */
  t_become_leader( 12UL );
  t_reclaim_due();
  t_credit();
  FD_TEST( tctx->yucacl_override && !RC( NO_BATCH ) );

  tile_new();
  t_become_leader( 10UL );
  t_own( 1 ); /* deferred: the slot stays pack's */
  t_reclaim_due();
  t_credit();
  FD_TEST( !tctx->yucacl_override && !RC( NO_BATCH ) && !tctx->yucacl_reclaim_until );

  /* A batch far ahead hides none for the slot */
  tile_new();
  t_own( 1 );
  t_batch( 1U, 1, 12UL,     1, 1, 10UL, w_a );
  t_batch( 2U, 1, 1UL<<40, 1, 1, 20UL, w_a );
  t_become_leader( 12UL );
  t_reclaim_due();
  t_credit();
  FD_TEST( tctx->yucacl_override && !RC( NO_BATCH ) );

  /* One of a retired builder's says nothing of the new one */
  tile_new();
  t_own( 1 );
  t_batch( 1U, 1, 12UL, 1, 1, 10UL, w_a );
  t_own( 2 );
  t_become_leader( 12UL );
  t_reclaim_due();
  t_credit();
  FD_TEST( !tctx->yucacl_override && RC( NO_BATCH )==1UL );
}

/* Batches only for later slots, of the window or far ahead, say nothing
   of the slot: it is taken back, and the one for the window answered
   OUTSIDE_LEADER_SLOT */

static void
test_tile_reclaim_later_only( void ) {
  static char const * w_a[1] = { "A" };
  tile_new();
  t_own( 1 );
  t_batch( 1U, 1, 13UL,    1, 1, 10UL, w_a );
  t_batch( 2U, 1, 1UL<<40, 1, 1, 20UL, w_a );
  t_become_leader( 12UL );
  t_reclaim_due();
  t_credit();
  FD_TEST( !tctx->yucacl_override && RC( NO_BATCH )==1UL && tctx->yucacl_reclaim_until==15UL );
  fd_yucacl_result_t const * res = t_result();
  FD_TEST( res && res->seq_id==1U && res->scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
}

/* Local transactions kept in client mode never cost a batch its place:
   pack full of them, the builder's batch goes in (evicting one), runs
   first, and nothing local runs until the block is back */

static void
test_tile_local_pool_full( void ) {
  tile_new();
  t_own( 1 );
  for( ulong k=0UL; k<DEPTH; k++ ) t_local( 5000UL+k, p_acct[ k%8UL ] );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==DEPTH && t_local_held()==DEPTH );
  t_become_leader( 10UL );
  static char const * w2[2] = { "A", "B" };
  t_batch( 1U, 1, 10UL, 2, 1, 10UL, w2 );
  FD_TEST( tctx->yucacl_work_cnt==1UL && fd_pack_avail_txn_cnt( tctx->pack )<=DEPTH );
  FD_TEST( tctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_ACCEPTED_IDX ]==1UL );
  t_credit();
  ulong cnt;
  fd_txn_e_t const * mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==2UL && mb->yucacl.seq_id==1U );
  t_execle_done( 0UL );
  for( ulong k=0UL; k<4UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
  /* A local insert into the full pool never evicts the batch's pending
     sibling */
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w2 );
  for( ulong k=0UL; k<DEPTH; k++ ) t_local( 9000UL+k, p_acct[ k%8UL ] );
  FD_TEST( tctx->yucacl_work_cnt==2UL );
  t_executed( 10UL, 1 ); t_executed( 11UL, 1 );
  t_execle_done( 0UL ); t_execle_done( 1UL );
  t_credit(); t_credit();
  ulong seen = 0UL;
  for( ulong i=0UL; i<2UL; i++ ) while( (mb = t_microblock( i, &cnt )) ) { FD_TEST( mb->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA ); seen += mb->yucacl.seq_id==2U; }
  FD_TEST( seen==1UL );
}

/* The builder's batches through the tile: in order, every idle execle
   taking the head, an atomic one whole, one that shares no account with
   those before it ahead of a head that waits; each landed tracked to
   the end */

static void
test_tile_client_mode( void ) {
  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );

  static char const * w_ab[2] = { "A", "B" };
  static char const * w_a [1] = { "A" };
  static char const * w_c [1] = { "C" };
  t_batch( 1U, 1, 10UL, 2, 1, 10UL, w_ab );
  t_batch( 2U, 1, 10UL, 1, 0, 20UL, w_a  );
  t_batch( 3U, 1, 10UL, 1, 1, 30UL, w_c  );
  t_local( 900UL, "Z" );
  FD_TEST( tctx->yucacl_work_cnt==3UL && !tctx->yucacl_scheduled_cnt );
  FD_TEST( tctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_ACCEPTED_IDX ]==3UL );

  ulong cnt;
  fd_txn_e_t const * mb;
  t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==2UL && mb[ 0 ].yucacl.seq_id==1U && mb[ 1 ].yucacl.batch_idx==1U && (mb[ 1 ].txnp->flags & FD_TXN_P_FLAGS_BUNDLE) );

  /* Batch 2 waits on batch 1's account; batch 3 shares none with
     either and runs ahead of it */
  t_credit();
  mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==3U && mb->yucacl.ord==1U );
  for( ulong k=0UL; k<4UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 1UL, &cnt ) && !t_microblock( 0UL, &cnt ) );

  t_execle_done( 0UL );
  t_credit(); t_credit(); /* a credit polls one busy execle */
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==2U && mb->yucacl.ord==2U && !(mb->txnp->flags & FD_TXN_P_FLAGS_BUNDLE) );
  FD_TEST( tctx->yucacl_scheduled_cnt==3UL && tctx->yucacl_work_cnt==3UL );
  FD_TEST( tctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_SCHEDULED_IDX ]==3UL );

  /* motor reports the members: a batch is done with its last */
  t_executed( 10UL, 1 );
  FD_TEST( tctx->yucacl_work_cnt==3UL );
  t_executed( 11UL, 1 );
  t_executed( 20UL, 0 );
  FD_TEST( tctx->yucacl_work_cnt==1UL );
  FD_TEST( tctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_LANDED_IDX   ]==1UL );
  FD_TEST( tctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_UNLANDED_IDX ]==1UL );
  FD_TEST( !t_result() ); /* execle and motor answer what ran */
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==1UL ); /* the local one waits */
}

/* The block back with pack in the middle of a slot: the old builder's
   pending batches are dropped (not moved, not answered), its scheduled
   ones still tracked, its late frags refused, and stock pack packs the
   rest of the slot */

static void
test_tile_handback( void ) {
  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );

  static char const * w_a[1] = { "A" };
  static char const * w_b[1] = { "B" };
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_a );
  t_batch( 3U, 1, 10UL, 1, 1, 30UL, w_b );
  t_credit();
  ulong cnt;
  FD_TEST( t_microblock( 0UL, &cnt ) && tctx->yucacl_scheduled_cnt==1UL && tctx->yucacl_work_cnt==3UL );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==2UL );

  /* fd_yucacl_block_release: RELEASING, then a new generation */
  t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING;
  t_gen    = (2UL<<1)|1UL;
  t_credit();
  FD_TEST( t_gen==(2UL<<1) && tctx->yucacl_ownership_gen==2 );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==0UL );
  FD_TEST( tctx->yucacl_work_cnt==1UL && tctx->yucacl_scheduled_cnt==1UL );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_HANDBACK_IDX )==2UL );
  FD_TEST( !t_result() );

  /* A frag of the old generation still on its way */
  t_batch( 4U, 1, 10UL, 1, 1, 40UL, w_b );
  FD_TEST( fd_pack_avail_txn_cnt( tctx->pack )==0UL && tctx->yucacl_work_cnt==1UL );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_RETIRED_IDX )==1UL );

  /* Stock pack from its next credit, same slot */
  t_status = 0UL;
  t_credit();
  t_local( 900UL, "B" );
  for( ulong k=0UL; k<3UL; k++ ) t_credit();
  fd_txn_e_t const * mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && cnt==1UL && sig_id( mb )==900UL );

  /* The scheduled batch still lands */
  t_executed( 10UL, 1 );
  FD_TEST( !tctx->yucacl_work_cnt );

  /* A new builder mid-slot: the slot stays pack's to its end, counted
     once; its batch for the slot waits, pack's own traffic goes */
  t_own( 3 );
  FD_TEST( !tctx->yucacl_override && tctx->yucacl_takeover_deferred==1UL && tctx->yucacl_deferred_slot==10UL );
  t_execle_done( 0UL ); t_execle_done( 1UL );
  t_batch( 5U, 3, 10UL, 1, 1, 50UL, w_a );
  t_local( 901UL, "C" );
  for( ulong k=0UL; k<3UL; k++ ) t_credit();
  ulong seen = 0UL, local = 0UL;
  for( ulong i=0UL; i<2UL; i++ ) while( (mb = t_microblock( i, &cnt )) ) { seen += mb->yucacl.seq_id==5U && mb->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA; local += sig_id( mb )==901UL; }
  FD_TEST( !seen && local==1UL && !tctx->yucacl_override );
  FD_TEST( !t_local_held() );
  FD_TEST( tctx->yucacl_takeover_deferred==1UL );
  pack_tile_yucacl_publish_leader_state( tctx, tstem, LONG_MAX/2L ); /* the slot's state says it is pack's */
  FD_TEST( tctx->yucacl_last_leader_state.slot==10UL && !tctx->yucacl_last_leader_state.owned && tctx->yucacl_last_leader_state.ownership_gen==3 );
  pack_tile_yucacl_metrics_write( tctx );
  FD_TEST( FD_MCNT_GET( PACK, YUCACL_TAKEOVER_DEFERRED )==1UL );

  /* The slot ends: the batch answered OUTSIDE_LEADER_SLOT, and the
     builder takes the block; the next slot opens the builder's, in its
     generation, and its batches go */
  t_execle_done( 0UL ); t_execle_done( 1UL );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit();
  FD_TEST( tctx->leader_slot==ULONG_MAX );
  t_credit();
  FD_TEST( tctx->yucacl_override );
  fd_yucacl_result_t const * res = t_result();
  FD_TEST( res && res->seq_id==5U && res->scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT && !t_result() );
  t_become_leader( 11UL );
  FD_TEST( tctx->yucacl_last_leader_state.slot==11UL && tctx->yucacl_last_leader_state.owned && tctx->yucacl_last_leader_state.ownership_gen==3 );
  t_batch( 6U, 3, 11UL, 1, 1, 60UL, w_a );
  for( ulong k=0UL; k<3UL; k++ ) t_credit();
  seen = 0UL;
  for( ulong i=0UL; i<2UL; i++ ) while( (mb = t_microblock( i, &cnt )) ) seen += mb->yucacl.seq_id==6U && mb->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA;
  FD_TEST( seen==1UL && tctx->yucacl_takeover_deferred==1UL );
}

/* What pack answers itself: a member that failed upstream, a batch for
   a slot that is over, one pack refuses, a duplicate, and the pending
   ones when the slot ends */

static void
test_tile_results( void ) {
  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );
  fd_yucacl_result_t const * res;

  /* Member 1 of 3 failed verify: the batch is answered, its first member
     never inserted */
  t_member( 1U, 5, 1, 10UL, 0, 3, 1, 10UL, "A", 0 );
  t_member( 1U, 5, 1, 10UL, 1, 3, 1, 11UL, "B", 1 );
  t_member( 1U, 5, 1, 10UL, 2, 3, 1, 12UL, "C", 0 );
  t_credit();
  res = t_result();
  FD_TEST( res && res->seq_id==1U && res->scheduler_gen==5 && res->slot==10UL && res->txn_cnt==3U && !res->execution_success );
  FD_TEST( res->batch_err==FD_YUCACL_BATCH_ERR_DESER && res->deser_index==1U &&
           res->deser_reason==yuca_types_DeserializationErrorReason_SANITIZE_ERROR );
  FD_TEST( !t_result() && !tctx->yucacl_work_cnt && !fd_pack_avail_txn_cnt( tctx->pack ) );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_PREPROCESS_FAILED_IDX )==1UL );

  /* For slot 9, which is over */
  static char const * w_a [1] = { "A" };
  static char const * w_aa[1] = { "AA" };
  t_batch( 2U, 1, 9UL, 1, 1, 20UL, w_a );
  t_credit();
  res = t_result();
  FD_TEST( res && res->seq_id==2U && res->scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_OUTSIDE_SLOT_IDX )==1UL );

  /* Refused by pack: an account twice, its queue time the 1 ms since
     its arrival */
  t_rx_ns = pack_tile_yucacl_now_ns( tctx )-1000000L;
  t_batch( 3U, 1, 10UL, 1, 1, 30UL, w_aa );
  t_rx_ns = 0L;
  t_credit();
  res = t_result();
  FD_TEST( res && res->seq_id==3U && res->scheduling_error==FD_YUCACL_SCHED_ERR_NONE && res->transaction_err_cnt==1U &&
           res->transaction_err[ 0 ]==yuca_types_TransactionErrorReason_ACCOUNT_LOADED_TWICE );
  FD_TEST( res->queue_us>=1000 && res->queue_us<60000 );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_INSERT_REFUSED_IDX )==1UL );

  /* Busy execles hold the next ones pending */
  t_member( 99U, 5, 1, 10UL, 0, 1, 1, 990UL, "X", 0 );
  t_credit();
  t_credit();
  FD_TEST( tctx->yucacl_scheduled_cnt==1UL );
  t_member( 4U, 5, 1, 10UL, 0, 1, 1, 40UL, "X", 0 );
  t_member( 5U, 5, 1, 10UL, 0, 1, 1, 50UL, "X", 0 );
  FD_TEST( tctx->yucacl_work_cnt==3UL );

  /* Batch 4 sent again pending: replaced, one answer owed; another
     batch led by its signature: refused */
  t_member( 4U, 5, 1, 10UL, 0, 1, 1, 40UL, "X", 0 );
  FD_TEST( tctx->yucacl_work_cnt==3UL && !t_result() );
  t_member( 6U, 5, 1, 10UL, 0, 1, 1, 40UL, "X", 0 );
  t_credit();
  res = t_result();
  FD_TEST( res && res->seq_id==6U && res->scheduling_error==yuca_types_SchedulingError_CONTAINER_FULL );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_DUPLICATE_IDX )==1UL );

  /* The slot ends: the pending ones for it will not run, 7, for the
     next, waits for it and runs in it */
  t_member( 7U, 5, 1, 12UL, 0, 1, 1, 70UL, "Y", 0 );
  t_become_leader( 12UL );
  FD_TEST( tctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_KEPT_PAST_SLOT_END_IDX ]==1UL );
  t_execle_done( 0UL );
  for( ulong k=0UL; k<3UL; k++ ) t_credit();
  ulong seen = 0UL;
  while( (res = t_result()) ) {
    FD_TEST( res->slot==10UL && res->scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
    seen |= 1UL<<res->seq_id;
  }
  FD_TEST( seen==((1UL<<4)|(1UL<<5)) );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_UNSCHEDULED_IDX )==2UL );
  ulong cnt;
  fd_txn_e_t const * mb = t_microblock( 0UL, &cnt ); /* 99's, in 10 */
  FD_TEST( mb && mb->yucacl.seq_id==99U );
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==7U && !t_microblock( 1UL, &cnt ) );
  FD_TEST( !fd_pack_avail_txn_cnt( tctx->pack ) );
  /* the scheduled one of 10 is forgotten with its slot, 7 tracked */
  FD_TEST( tctx->yucacl_work_cnt==1UL && tctx->yucacl_scheduled_cnt==1UL );
  FD_TEST( tctx->yucacl_work[ pack_yucacl_work_dlist_idx_peek_head( tctx->yucacl_scheduled, tctx->yucacl_work ) ].seq_id==7U );
}

/* The builder the crank names in client mode: the one the block engine
   last reported, stale or not, none without a report (then no
   initializer, and the batch waits) */

static void
test_tile_crank_builder( void ) {
  tile_new();
  block_builder_info_t top[1] = {{ .commission = 3UL }};
  long now = fd_tickcount();
  int ready = 1;

  FD_TEST( pack_tile_yucacl_crank_meta( tctx, top, 0, &ready, now )==top && ready==1 ); /* stock: the bundle's own */
  FD_TEST( pack_tile_yucacl_crank_meta( tctx, NULL, 1, &ready, now )==NULL );
  ready = 0;
  FD_TEST( pack_tile_yucacl_crank_meta( tctx, top, 1, &ready, now )==NULL && !ready ); /* the head may not run yet */

  ready = 1;
  FD_TEST( pack_tile_yucacl_crank_meta( tctx, top, 1, &ready, now )==NULL && !ready );
  FD_TEST( tctx->yucacl_crank_builder[ FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_V_UNAVAILABLE_IDX ]==1UL );

  static fd_yucacl_fee_t fee;
  tctx->yucacl_fee = &fee;
  uchar pk[ 32 ];
  for( ulong i=0UL; i<32UL; i++ ) pk[ i ] = (uchar)( 0x70+i );
  long now_ns = fd_clock_tile_tickcount_to_wallclock( tctx->clock, now );
  fd_yucacl_fee_write( &fee, pk, 8UL, now_ns+(long)1e9 );
  ready = 1;
  block_builder_info_t const * meta = pack_tile_yucacl_crank_meta( tctx, top, 1, &ready, now );
  FD_TEST( meta==tctx->yucacl_fee_meta && ready==-1 && meta->commission==8UL && fd_memeq( meta->commission_pubkey->b, pk, 32UL ) );
  FD_TEST( tctx->yucacl_crank_builder[ FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_V_BLOCK_ENGINE_IDX ]==1UL );

  fd_yucacl_fee_write( &fee, pk, 9UL, now_ns-1L );
  ready = 1;
  meta = pack_tile_yucacl_crank_meta( tctx, top, 1, &ready, now );
  FD_TEST( meta && meta->commission==9UL );
  FD_TEST( tctx->yucacl_crank_builder[ FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_V_BLOCK_ENGINE_STALE_IDX ]==1UL );

  /* An initializer deleted before it ran: the config as before it, and
     without the yucacl tile as stock (the config stays) */
  memset( tctx->crank->prev_config, 0x11, sizeof(tctx->crank->prev_config) );
  memset( tctx->yucacl_prev_config_before_ib, 0x22, sizeof(tctx->yucacl_prev_config_before_ib) );
  ulong * status = tctx->yucacl_status;
  tctx->yucacl_status = NULL;
  pack_tile_yucacl_ib_deleted( tctx );
  FD_TEST( ((uchar *)tctx->crank->prev_config)[ 0 ]==0x11 );
  tctx->yucacl_status = status;
  pack_tile_yucacl_ib_deleted( tctx );
  FD_TEST( ((uchar *)tctx->crank->prev_config)[ 0 ]==0x22 );
}

static ulong
t_hist_cnt( fd_histf_t * h ) {
  ulong n = 0UL;
  for( ulong i=0UL; i<FD_HISTF_BUCKET_CNT; i++ ) n += fd_histf_cnt( h, i );
  return n;
}

/* The Yuca batches' timing in pack: each slot's first insert and
   schedule, the first schedule's delay, a batch's arrival to its first
   outcome, the batches given up while assembled */

static void
test_tile_timing( void ) {
  tile_new();
  ulong * ins = tctx->yucacl_first_insert;
  ulong * sch = tctx->yucacl_first_schedule;
#define FE( v ) FD_METRICS_ENUM_YUCACL_FIRST_EVENT_V_##v##_IDX
  static char const * w_a[1] = { "A" };
  static char const * w_b[1] = { "B" };

  /* The first slot */
  t_own( 1 );
  t_become_leader( 10UL );
  FD_TEST( tctx->yucacl_became_leader_ns>0L && !tctx->yucacl_first_insert_ns && !tctx->yucacl_first_schedule_ns );

  /* A batch that came 1 ms ago: taken whole, then scheduled; its first
     outcome sampled once, as is the slot's first schedule, and carried
     to execle as the batch's queue time */
  long now_ns = pack_tile_yucacl_now_ns( tctx );
  t_rx_ns = now_ns-1000000L;
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  FD_TEST( tctx->yucacl_first_insert_ns>=now_ns && !t_hist_cnt( tctx->yucacl_rx_to_first_outcome ) );
  t_credit();
  ulong cnt;
  fd_txn_e_t const * mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.queue_us>=1000 && mb->yucacl.queue_us<60000 );
  FD_TEST( tctx->yucacl_first_schedule_ns>=tctx->yucacl_first_insert_ns );
  FD_TEST( t_hist_cnt( tctx->yucacl_first_schedule_delay )==1UL );
  FD_TEST( fd_histf_sum( tctx->yucacl_first_schedule_delay )==(ulong)( tctx->yucacl_first_schedule_ns-tctx->yucacl_became_leader_ns ) );
  FD_TEST( t_hist_cnt( tctx->yucacl_rx_to_first_outcome )==1UL && fd_histf_sum( tctx->yucacl_rx_to_first_outcome )>=1000000UL );
  t_execle_done( 0UL );
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_b );
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) || t_microblock( 1UL, &cnt ) );
  FD_TEST( t_hist_cnt( tctx->yucacl_first_schedule_delay )==1UL && t_hist_cnt( tctx->yucacl_rx_to_first_outcome )==2UL );

  /* A batch given up when a new one starts before it is whole: its
     outcome sampled, counted NewBatch */
  t_member( 3U, 5, 1, 10UL, 0, 2, 1, 30UL, "C", 0 );
  t_member( 4U, 5, 1, 10UL, 0, 1, 1, 40UL, "D", 0 );
  FD_TEST( tctx->yucacl_abandoned[ FD_METRICS_ENUM_YUCACL_ABANDON_V_NEW_BATCH_IDX ]==1UL );
  FD_TEST( t_hist_cnt( tctx->yucacl_rx_to_first_outcome )==3UL );

  /* A batch half assembled when the slot ends: SlotEnd */
  t_member( 5U, 5, 1, 10UL, 0, 2, 1, 50UL, "E", 0 );

  /* Slot 11 follows 10: 10's first insert and schedule came before its
     end; 4, pending, dropped with its slot */
  t_become_leader( 11UL );
  FD_TEST( tctx->yucacl_last_finished_slot==10UL );
  FD_TEST( ins[ FE( BEFORE_END ) ]==1UL && sch[ FE( BEFORE_END ) ]==1UL );
  FD_TEST( tctx->yucacl_abandoned[ FD_METRICS_ENUM_YUCACL_ABANDON_V_SLOT_END_IDX ]==1UL );
  FD_TEST( t_hist_cnt( tctx->yucacl_rx_to_first_outcome )==4UL ); /* 4 unscheduled */
  FD_TEST( !tctx->yucacl_first_insert_ns && !tctx->yucacl_first_schedule_ns );

  /* Slot 13: 11 had neither */
  t_become_leader( 13UL );
  FD_TEST( ins[ FE( NONE ) ]==1UL && sch[ FE( NONE ) ]==1UL );

  /* A batch taken after 13's end, before pack closes it: AfterEnd; the
     slot closes before it is scheduled.  5, given up at 11's end, is
     answered as 6 starts: its first outcome, not given up twice */
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_execle_done( 0UL ); t_execle_done( 1UL );
  t_batch( 6U, 1, 13UL, 1, 1, 60UL, w_a );
  FD_TEST( t_hist_cnt( tctx->yucacl_rx_to_first_outcome )==5UL );
  FD_TEST( tctx->yucacl_abandoned[ FD_METRICS_ENUM_YUCACL_ABANDON_V_NEW_BATCH_IDX ]==1UL );
  t_credit();
  FD_TEST( tctx->leader_slot==ULONG_MAX && tctx->yucacl_last_finished_slot==13UL );
  FD_TEST( ins[ FE( AFTER_END ) ]==1UL && sch[ FE( NONE ) ]==2UL );
  FD_TEST( t_hist_cnt( tctx->yucacl_rx_to_first_outcome )==6UL );
  /* pack's own answers carry the queue time too: 3, given up when 4
     started, came 1 ms before it */
  fd_yucacl_result_t const * res;
  while( (res = t_result()) && res->seq_id!=3U );
  FD_TEST( res && res->batch_err==FD_YUCACL_BATCH_ERR_DESER && res->queue_us>=1000 && res->queue_us<60000 );

  pack_tile_yucacl_metrics_write( tctx );
  FD_TEST( FD_MCNT_GET( PACK, YUCACL_SLOT_FIRST_INSERT_AFTER_END )==1UL && FD_MCNT_GET( PACK, YUCACL_SLOT_FIRST_SCHEDULE_NONE )==2UL );
  FD_TEST( FD_MCNT_GET( PACK, YUCACL_BATCH_ABANDONED_SLOT_END )==1UL && FD_MCNT_GET( PACK, YUCACL_BATCH_ABANDONED_NEW_BATCH )==1UL );
  FD_TEST( FD_MHIST_SUM( PACK, YUCACL_RX_TO_FIRST_OUTCOME_NANOS )==fd_histf_sum( tctx->yucacl_rx_to_first_outcome ) );

  /* Without the yucacl tile: nothing counted */
  ulong * status = tctx->yucacl_status;
  tctx->yucacl_status = NULL;
  t_become_leader( 14UL );
  t_become_leader( 16UL );
  FD_TEST( ins[ FE( NONE ) ]==1UL && sch[ FE( NONE ) ]==2UL );
  tctx->yucacl_status = status;
  t_rx_ns = 0L;
#undef FE
}

/* t_spin waits ns of wallclock */

static void
t_spin( long ns ) {
  long t0 = fd_log_wallclock();
  while( fd_log_wallclock()-t0<ns ) FD_SPIN_PAUSE();
}

#define WAIT( v ) tctx->yucacl_wait_ns[ FD_METRICS_ENUM_YUCACL_BATCH_WAIT_V_##v##_IDX ]
#define HC( v )   tctx->yucacl_head_conflict[ FD_METRICS_ENUM_YUCACL_HEAD_CONFLICT_V_##v##_IDX ]

/* Where the arrival to first outcome time of the batches went: the
   pipeline to pack's insert, queued behind earlier batches, and at the
   head by what it waited on (a conflict, no execle idle); its parts add
   up to the histogram's sum.  The head waiting on a conflict counts, once
   per wait, whether a batch behind it ran ahead. */

/* A batch ahead of a head that waits on a conflict: never one that
   shares an account with a batch it passes, nor past a batch for a
   later slot, nor while the head is not ready; searched for once per
   change; numbered as it runs, and what it passed still answered at
   the slot's end */

#define OV( v ) tctx->yucacl_overtake[ FD_METRICS_ENUM_YUCACL_OVERTAKE_V_##v##_IDX ]

static void
test_tile_overtake( void ) {
  static char const * w_a[1] = { "A" };
  static char const * w_b[1] = { "B" };
  static char const * w_c[1] = { "C" };
  static char const * w_d[1] = { "D" };
  ulong cnt;
  fd_txn_e_t const * mb;

  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && mb->yucacl.seq_id==1U );
  uint ord0 = mb->yucacl.ord;

  /* 2 waits on 1's A, 3 on 2's: searched once */
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_a );
  t_batch( 3U, 1, 10UL, 1, 1, 30UL, w_a );
  for( ulong k=0UL; k<8UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
  FD_TEST( OV( NONE )==1UL && !OV( RAN ) && !OV( REFUSED ) && HC( NEXT_BLOCKED )==1UL );

  /* 4 comes, free: searched again, it runs, on the idle execle */
  t_batch( 4U, 1, 10UL, 1, 1, 40UL, w_c );
  t_credit();
  mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==4U && mb->yucacl.ord==ord0+1U );
  FD_TEST( !mb->yucacl.head_us && !mb->yucacl.not_ready_us );
  FD_TEST( OV( NONE )==1UL && OV( RAN )==1UL && HC( NEXT_BLOCKED )==1UL && !HC( NEXT_RUNNABLE ) );

  /* 5 comes with no execle idle; 4's is done: searched again */
  t_batch( 5U, 1, 10UL, 1, 1, 50UL, w_d );
  for( ulong k=0UL; k<4UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) && OV( RAN )==1UL );
  t_execle_done( 1UL );
  for( ulong k=0UL; k<4UL; k++ ) t_credit();
  mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==5U && mb->yucacl.ord==ord0+2U && OV( RAN )==2UL );
  FD_TEST( tctx->yucacl_head_state==FD_METRICS_ENUM_YUCACL_BATCH_WAIT_V_CONFLICT_IDX );
  FD_TEST( pack_tile_yucacl_pending_cnt( tctx )==2UL && !t_result() );

  /* The slot ends: 2 and 3, passed, are answered, once, in order; 4
     and 5 are the execles' to answer */
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_execle_done( 0UL ); t_execle_done( 1UL );
  for( ulong k=0UL; k<4UL; k++ ) t_credit();
  for( uint s=2U; s<=3U; s++ ) {
    fd_yucacl_result_t const * res = t_result();
    FD_TEST( res && res->seq_id==s && res->slot==10UL && !res->execution_success && res->ord==ord0+1U+s );
  }
  FD_TEST( !t_result() && !pack_tile_yucacl_pending_cnt( tctx ) && tctx->leader_slot==ULONG_MAX );
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );

  /* A batch for a later slot behind the head holds those behind it: 4,
     free, does not pass 3 */
  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) );
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_a );
  t_batch( 3U, 1, 11UL, 1, 1, 30UL, w_c );
  t_batch( 4U, 1, 10UL, 1, 1, 40UL, w_d );
  for( ulong k=0UL; k<8UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
  FD_TEST( OV( NONE )==1UL && !OV( RAN ) && HC( NO_NEXT )==1UL );
  t_execle_done( 0UL );
  for( ulong k=0UL; k<8UL; k++ ) t_credit();
  mb = t_microblock( 0UL, &cnt );
  if( !mb ) mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && mb->yucacl.seq_id==2U );
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
  FD_TEST( pack_tile_yucacl_pending_cnt( tctx )==2UL && OV( NONE )==1UL && !OV( RAN ) );

  /* and at the head, not ready, holds them all */
  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );
  t_batch( 1U, 1, 11UL, 1, 1, 10UL, w_a );
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_b );
  for( ulong k=0UL; k<8UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
  FD_TEST( !OV( NONE ) && !OV( RAN ) && !OV( REFUSED ) && pack_tile_yucacl_pending_cnt( tctx )==2UL );

  /* So does a head that does not fit, here its account's write cost
     limit (K, written 8 times before), while work in flight may still
     make room for it */
  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );
  static char const * w_k[1] = { "K" };
  t_compute = 1400000U;
  for( uint s=0U; s<8U; s++ ) {
    t_batch( 100U+s, 1, 10UL, 1, 1, 1000UL+s, w_k );
    t_credit();
    FD_TEST( t_microblock( 0UL, &cnt ) );
    t_execle_done( 0UL );
    t_credit();
  }
  t_compute = 10000U;
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) );
  t_compute = 1400000U;
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_k );
  t_compute = 10000U;
  t_batch( 3U, 1, 10UL, 1, 1, 30UL, w_d );
  for( ulong k=0UL; k<8UL; k++ ) t_credit();
  ulong dnf_idx;
  FD_TEST( fd_pack_yucacl_does_not_fit( tctx->pack, &dnf_idx )==FD_PACK_YUCACL_DNF_WRITE_COST );
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) && !t_result() );
  FD_TEST( !OV( NONE ) && !OV( RAN ) && !OV( REFUSED ) && pack_tile_yucacl_pending_cnt( tctx )==2UL );

  /* An execle done frees accounts with no input read: with a third
     execle, 1 (A) and 2 (C) in flight, 3 waits on A and 4 on C, until
     2 is done */
  tile_new();
  t_third_execle();
  t_own( 1 );
  t_become_leader( 10UL );
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_c );
  for( ulong k=0UL; k<2UL; k++ ) t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) && t_microblock( 1UL, &cnt ) );
  t_batch( 3U, 1, 10UL, 1, 1, 30UL, w_a );
  t_batch( 4U, 1, 10UL, 1, 1, 40UL, w_c );
  for( ulong k=0UL; k<8UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) && !t_microblock( 2UL, &cnt ) );
  FD_TEST( OV( NONE )==1UL && !OV( RAN ) );
  t_execle_done( 1UL );
  for( ulong k=0UL; k<8UL; k++ ) t_credit();
  mb = t_microblock( 1UL, &cnt );
  if( !mb ) mb = t_microblock( 2UL, &cnt );
  FD_TEST( mb && mb->yucacl.seq_id==4U && OV( RAN )==1UL );

  /* A batch that ran ahead leaves the next free one to the next idle
     execle, even one idle again as at the last search: 3 runs on
     execle 1 and is done before the next credit, then 4 */
  tile_new();
  t_third_execle();
  t_own( 1 );
  t_become_leader( 10UL );
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) );
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_a );
  t_batch( 3U, 1, 10UL, 1, 1, 30UL, w_c );
  t_batch( 4U, 1, 10UL, 1, 1, 40UL, w_d );
  t_credit();
  mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && mb->yucacl.seq_id==3U && tctx->execle_idle_bitset==4UL );
  t_execle_done( 1UL );
  tctx->poll_cursor = 0; /* execle 1 is polled next */
  t_credit();
  mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && mb->yucacl.seq_id==4U && OV( RAN )==2UL );
}

static void
test_tile_wait_split( void ) {
  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );
  static char const * w_ab[2] = { "A", "B" };
  static char const * w_a [1] = { "A" };
  static char const * w_c [1] = { "C" };
  static char const * w_e [1] = { "E" };
  t_rx_ns = pack_tile_yucacl_now_ns( tctx )-1000000L;
  t_batch( 1U, 1, 10UL, 2, 1, 10UL, w_ab );
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_a  );
  t_batch( 3U, 1, 10UL, 1, 1, 30UL, w_c  );

  ulong cnt;
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) && cnt==2UL );

  /* Batch 2 waits on batch 1's A; batch 3, disjoint, runs ahead of it:
     counted once for the wait.  It never waited at the head. */
  for( ulong k=0UL; k<4UL; k++ ) t_credit();
  FD_TEST( HC( NEXT_RUNNABLE )==1UL && !HC( NEXT_BLOCKED ) && !HC( NO_NEXT ) );
  fd_txn_e_t const * mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==3U && !mb->yucacl.head_us && !mb->yucacl.not_ready_us );
  t_spin( 20000L );
  t_execle_done( 0UL );
  t_credit(); t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==1UL );
  FD_TEST( WAIT( CONFLICT )>=20000UL );
  /* The result of batch 2 says so: at the head 20 us on a conflict,
     through batch 3 running ahead, none of it on the leader not being
     ready */
  FD_TEST( mb->yucacl.seq_id==2U && mb->yucacl.head_us>=20 && !mb->yucacl.not_ready_us && mb->yucacl.head_us<=mb->yucacl.queue_us );
  FD_TEST( (ulong)mb->yucacl.head_us==fd_ulong_min( ( WAIT( CONFLICT )+WAIT( DOES_NOT_FIT ) )/1000UL, USHORT_MAX ) );

  /* Both execles busy: batch 4 waits for one */
  t_batch( 4U, 1, 10UL, 1, 1, 40UL, w_e );
  t_credit();
  t_spin( 20000L );
  t_execle_done( 1UL );
  mb = NULL;
  for( ulong k=0UL; k<4UL && !(mb = t_microblock( 1UL, &cnt )); k++ ) t_credit();
  FD_TEST( WAIT( EXECLE_BUSY )>=20000UL );
  FD_TEST( mb && mb->yucacl.seq_id==4U && mb->yucacl.not_ready_us>=20 && !mb->yucacl.head_us && mb->yucacl.not_ready_us<=mb->yucacl.queue_us );
  FD_TEST( WAIT( PIPELINE )>=4UL*1000000UL && t_hist_cnt( tctx->yucacl_rx_to_first_outcome )==4UL );
  ulong sum = 0UL;
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_BATCH_WAIT_CNT; i++ ) sum += tctx->yucacl_wait_ns[ i ];
  FD_TEST( sum==fd_histf_sum( tctx->yucacl_rx_to_first_outcome ) );

  /* The slot ends */
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit();
  FD_TEST( tctx->leader_slot==ULONG_MAX );
  pack_tile_yucacl_metrics_write( tctx );
  FD_TEST( FD_MCNT_GET( PACK, YUCACL_HEAD_CONFLICT_NEXT_RUNNABLE )==1UL );
  FD_TEST( FD_MCNT_GET( PACK, YUCACL_BATCH_WAIT_DURATION_NANOS_CONFLICT )==WAIT( CONFLICT ) );

  /* A slot that schedules nothing */
  t_become_leader( 11UL );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit();
  FD_TEST( tctx->leader_slot==ULONG_MAX );

  /* The batch behind the head shares the head's D: blocked; none behind
     the head: none */
  t_execle_done( 0UL ); t_execle_done( 1UL );
  t_credit(); t_credit();
  static char const * w_ad[1] = { "AD" };
  static char const * w_d [1] = { "D"  };
  t_become_leader( 12UL );
  t_batch( 5U, 1, 12UL, 2, 1, 50UL, w_ab );
  t_batch( 6U, 1, 12UL, 1, 1, 60UL, w_ad );
  t_batch( 7U, 1, 12UL, 1, 1, 70UL, w_d  );
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) && cnt==2UL );
  t_credit();
  FD_TEST( HC( NEXT_RUNNABLE )==1UL && HC( NEXT_BLOCKED )==1UL && !HC( NO_NEXT ) );
  t_become_leader( 13UL ); /* 6 and 7 dropped with 12 */
  t_execle_done( 0UL );
  t_credit();
  t_batch( 8U, 1, 13UL, 2, 1, 80UL, w_ab );
  t_batch( 9U, 1, 13UL, 1, 1, 90UL, w_a  );
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) || t_microblock( 1UL, &cnt ) );
  t_credit();
  FD_TEST( HC( NO_NEXT )==1UL );
  sum = 0UL;
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_BATCH_WAIT_CNT; i++ ) sum += tctx->yucacl_wait_ns[ i ];
  FD_TEST( sum==fd_histf_sum( tctx->yucacl_rx_to_first_outcome ) );

  /* The batch behind the head is for the next slot: none */
  t_become_leader( 14UL );
  t_execle_done( 0UL ); t_execle_done( 1UL );
  t_credit(); t_credit();
  t_batch( 10U, 1, 14UL, 2, 1, 100UL, w_ab );
  t_batch( 11U, 1, 14UL, 1, 1, 110UL, w_a  );
  t_batch( 12U, 1, 15UL, 1, 1, 120UL, w_c  );
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) || t_microblock( 1UL, &cnt ) );
  t_credit();
  FD_TEST( HC( NO_NEXT )==2UL && HC( NEXT_RUNNABLE )==1UL );

  /* The head sent again while it waits is replaced in its work slot:
     the new one is timed from its own insert, not as the head it
     replaced, and the parts still add up */
  t_become_leader( 16UL );
  t_execle_done( 0UL ); t_execle_done( 1UL );
  t_credit(); t_credit();
  t_batch( 13U, 1, 16UL, 2, 1, 130UL, w_ab );
  t_batch( 14U, 1, 16UL, 1, 1, 140UL, w_a  );
  t_credit();
  ulong busy = t_microblock( 0UL, &cnt ) ? 0UL : 1UL;
  t_credit();
  ulong head = tctx->yucacl_head_idx;
  FD_TEST( head!=ULONG_MAX && tctx->yucacl_head_state==FD_METRICS_ENUM_YUCACL_BATCH_WAIT_V_CONFLICT_IDX );
  t_spin( 20000L );
  t_batch( 14U, 1, 16UL, 1, 1, 140UL, w_a );
  FD_TEST( pack_yucacl_work_dlist_idx_peek_head( tctx->yucacl_pending, tctx->yucacl_work )==head ); /* the same work slot */
  t_credit();
  t_execle_done( busy );
  for( ulong k=0UL; k<4UL && !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ); k++ ) t_credit();
  sum = 0UL;
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_BATCH_WAIT_CNT; i++ ) sum += tctx->yucacl_wait_ns[ i ];
  FD_TEST( sum==fd_histf_sum( tctx->yucacl_rx_to_first_outcome ) );
  t_rx_ns = 0L;
}
#undef WAIT
#undef HC

/* t_local_sig is t_local with the first byte of the transaction's
   signature */

static void
t_local_sig( ulong id,
             uchar sig0,
             uchar source_tpu ) {
  fd_txn_p_t txnp[1];
  make_txn( txnp, id, 10000U, 5.0, "N", "" );
  txnp->payload[ 1 ] = sig0;
  t_send_txnm( t_txnm( txnp, source_tpu ) );
}

static fd_yucacl_slot_t const *
t_slot( void ) {
  ulong sig = 1UL, sz = 0UL;
  fd_yucacl_slot_t const * slot = tlink_next( T_OUT_SLOT, &sig, &sz );
  FD_TEST( !slot || ( !sig && sz==sizeof(fd_yucacl_slot_t) ) );
  return slot;
}

/* What pack counted in each leader slot, for the builder that owned it:
   one frag as the slot ends.  The local transactions dropped and the
   signatures sampled of them (first byte below 4) are those of the
   slot, the batches' counts those since the slot before. */

static void
test_tile_slot_counts( void ) {
#define LD( v ) FD_TXN_M_TPU_SOURCE_##v
#define BS( v ) FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_##v##_IDX
  tile_new();
  t_own( 1 );
  static char const * w_a[1] = { "A" };
  static char const * w_b[1] = { "B" };
  t_local_sig( 1UL, 0, FD_TXN_M_TPU_SOURCE_QUIC ); /* dropped while another validator leads: no slot's */
  t_local_sig( 2UL, 9, FD_TXN_M_TPU_SOURCE_QUIC );
  t_rx_ns = pack_tile_yucacl_now_ns( tctx )-1000000L;
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a ); /* for slot 10, before it opens */
  t_rx_ns = 0L;
  FD_TEST( t_local_held()==2UL && !t_slot() );

  t_become_leader( 10UL );
  t_local_sig( 3UL, 3,   FD_TXN_M_TPU_SOURCE_QUIC   );
  t_local_sig( 4UL, 4,   FD_TXN_M_TPU_SOURCE_QUIC   ); /* not sampled */
  t_local_sig( 5UL, 0,   FD_TXN_M_TPU_SOURCE_UDP    );
  t_local_sig( 6UL, 255, FD_TXN_M_TPU_SOURCE_BUNDLE );
  t_local_sig( 7UL, 2,   200UL                      );
  ulong cnt;
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) && cnt==1UL );
  FD_TEST( !t_slot() );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit();
  FD_TEST( tctx->leader_slot==ULONG_MAX );
  t_credit(); /* published at the credit after the one that ended the slot */
  fd_yucacl_slot_t const * slot = t_slot();
  FD_TEST( slot && slot->slot==10UL && slot->owned==1 && !t_slot() );
  FD_TEST( slot->local_held[ LD( QUIC ) ]==2UL && slot->local_held[ LD( UDP ) ]==1UL && slot->local_held[ LD( BUNDLE ) ]==1UL &&
           slot->local_held[ 0 ]==1UL && !slot->local_held[ LD( GOSSIP ) ] && !slot->local_held[ LD( TXSEND ) ] );
  FD_TEST( slot->sig_sampled==3UL && slot->sig[ 0 ][ 0 ]==3 && slot->sig[ 1 ][ 0 ]==0 && slot->sig[ 2 ][ 0 ]==2 );
  fd_txn_p_t txnp[1];
  make_txn( txnp, 5UL, 10000U, 5.0, "N", "" );
  txnp->payload[ 1 ] = 0;
  FD_TEST( fd_memeq( slot->sig[ 1 ], txnp->payload+1UL, 64UL ) );
  FD_TEST( slot->batch[ BS( RECEIVED ) ]==1UL && slot->batch[ BS( ACCEPTED ) ]==1UL && slot->batch[ BS( SCHEDULED ) ]==1UL );
  FD_TEST( slot->first_schedule_delay_ns>0L );
  ulong wait = 0UL;
  for( ulong i=0UL; i<6UL; i++ ) wait += slot->wait_ns[ i ];
  FD_TEST( wait==fd_histf_sum( tctx->yucacl_rx_to_first_outcome ) && wait>0UL );

  /* The next slot's counts are its own: a batch, no local transaction
     dropped in it (one between the slots), more sampled signatures
     than the frag lists */
  t_execle_done( 0UL );
  t_credit();
  t_local_sig( 8UL, 1, FD_TXN_M_TPU_SOURCE_QUIC );
  t_become_leader( 11UL );
  t_batch( 2U, 1, 11UL, 1, 1, 20UL, w_b );
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) || t_microblock( 1UL, &cnt ) );
  for( ulong id=100UL; id<100UL+FD_YUCACL_SLOT_SIG_MAX+8UL; id++ ) t_local_sig( id, 1, FD_TXN_M_TPU_SOURCE_TXSEND );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit(); t_credit();
  slot = t_slot();
  FD_TEST( slot && slot->slot==11UL && slot->owned==1 );
  FD_TEST( slot->local_held[ LD( TXSEND ) ]==FD_YUCACL_SLOT_SIG_MAX+8UL && !slot->local_held[ LD( QUIC ) ] && !slot->local_held[ LD( UDP ) ] );
  FD_TEST( slot->sig_sampled==FD_YUCACL_SLOT_SIG_MAX+8UL );
  for( ulong i=0UL; i<FD_YUCACL_SLOT_SIG_MAX; i++ ) {
    ulong id; fd_memcpy( &id, slot->sig[ i ], 8UL );
    FD_TEST( ( id>>8 )==( ( 100UL+i )>>8 ) && slot->sig[ i ][ 0 ]==1 && slot->sig[ i ][ 8 ]=='g' );
  }
  FD_TEST( slot->batch[ BS( RECEIVED ) ]==1UL && slot->batch[ BS( SCHEDULED ) ]==1UL );

  /* A slot that schedules nothing: no delay, no counts, and no
     signature of a transaction dropped after it ended, before its
     frag is published */
  t_become_leader( 12UL );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit();
  t_local_sig( 300UL, 1, FD_TXN_M_TPU_SOURCE_QUIC );
  t_credit();
  slot = t_slot();
  FD_TEST( slot && slot->slot==12UL && !slot->first_schedule_delay_ns && !slot->sig_sampled && !slot->batch[ BS( RECEIVED ) ] );
  for( ulong i=0UL; i<6UL; i++ ) FD_TEST( !slot->local_held[ i ] && !slot->wait_ns[ i ] );

  /* A slot pack packs with the block its own says so */
  tile_new();
  t_become_leader( 20UL );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit(); t_credit();
  slot = t_slot();
  FD_TEST( slot && slot->slot==20UL && !slot->owned );
#undef LD
#undef BS
}

/* t_sig_is checks sig is that of t_local_sig( id, sig0, ... ) */

static int
t_sig_is( uchar const * sig,
          ulong         id,
          uchar         sig0 ) {
  fd_txn_p_t txnp[1];
  make_txn( txnp, id, 10000U, 5.0, "N", "" );
  txnp->payload[ 1 ] = sig0;
  return fd_memeq( sig, txnp->payload+1UL, 64UL );
}

/* The Block Engine packets held outside the window with the forward
   window closed (the next leader slot unknown or over
   FD_YUCACL_FWD_LEAD_SLOTS ahead) are sampled into the frag of the
   next owned slot, then counted again from none.  Neither those
   forwarded before the window, nor those in it, nor another source's,
   and the slot's own sample is unchanged. */

static void
test_tile_held_outside( void ) {
  tile_new();
  t_own( 1 );
  t_local_sig( 1UL, 0, FD_TXN_M_TPU_SOURCE_BUNDLE ); /* no next leader slot known */
  t_local_sig( 2UL, 9, FD_TXN_M_TPU_SOURCE_BUNDLE ); /* not sampled */
  t_local_sig( 3UL, 0, FD_TXN_M_TPU_SOURCE_QUIC   );
  t_next_leader( 9UL, 30UL );
  t_local_sig( 4UL, 3, FD_TXN_M_TPU_SOURCE_BUNDLE ); /* 21 ahead */
  t_next_leader( 10UL, 30UL );
  t_local_sig( 5UL, 0, FD_TXN_M_TPU_SOURCE_BUNDLE ); /* 20 ahead: forwarded */
  FD_TEST( tctx->yucacl_held_outside_sampled==2UL );

  t_become_leader( 30UL );
  t_local_sig( 6UL, 2, FD_TXN_M_TPU_SOURCE_BUNDLE );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit(); t_credit();
  fd_yucacl_slot_t const * slot = t_slot();
  FD_TEST( slot && slot->slot==30UL && slot->owned==1 );
  FD_TEST( slot->held_outside_sampled==2UL && t_sig_is( slot->held_outside_sig[ 0 ], 1UL, 0 ) && t_sig_is( slot->held_outside_sig[ 1 ], 4UL, 3 ) );
  FD_TEST( slot->sig_sampled==1UL && t_sig_is( slot->sig[ 0 ], 6UL, 2 ) );
  FD_TEST( !tctx->yucacl_held_outside_sampled );

  /* Between the window's slots, in it: none; the next slot carries none */
  t_local_sig( 7UL, 0, FD_TXN_M_TPU_SOURCE_BUNDLE );
  t_become_leader( 31UL );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit(); t_credit();
  slot = t_slot();
  FD_TEST( slot && slot->slot==31UL && !slot->held_outside_sampled && !slot->sig_sampled );

  /* After the window: of more than the frag lists, the first listed,
     all counted; a slot pack packs with the block its own does not take
     them */
  for( ulong id=100UL; id<100UL+FD_YUCACL_SLOT_SIG_MAX+8UL; id++ ) t_local_sig( id, 1, FD_TXN_M_TPU_SOURCE_BUNDLE );
  t_status = 0UL;
  t_credit();
  FD_TEST( !tctx->yucacl_override );
  t_become_leader( 40UL );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit(); t_credit();
  slot = t_slot();
  FD_TEST( slot && slot->slot==40UL && !slot->owned && !slot->held_outside_sampled );
  t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE;
  t_credit();
  FD_TEST( tctx->yucacl_override );
  t_become_leader( 41UL );
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit(); t_credit();
  slot = t_slot();
  FD_TEST( slot && slot->slot==41UL && slot->owned==1 && slot->held_outside_sampled==FD_YUCACL_SLOT_SIG_MAX+8UL && !slot->sig_sampled );
  for( ulong i=0UL; i<FD_YUCACL_SLOT_SIG_MAX; i++ ) FD_TEST( t_sig_is( slot->held_outside_sig[ i ], 100UL+i, 1 ) );
}

/* The first schedule's delay in the slots 2 to 4 of a leader window,
   each on our previous slot, apart from the window's first slot: not
   in a window's first slot (12, and 16 though on our 15), nor in a
   slot that starts its window mid-window on a block not ours (15) */

static void
test_tile_window_timing( void ) {
  tile_new();
  static char const * w_a[1] = { "A" };
  t_own( 1 );
  ulong const slot  [ 4 ] = { 12UL, 13UL, 15UL, 16UL };
  ulong const parent[ 4 ] = { 11UL, 12UL, 14UL, 15UL };
  int   const win   [ 4 ] = { 0,    1,    0,    0    };
  ulong win_cnt = 0UL;
  ulong win_sum = 0UL;
  for( ulong k=0UL; k<4UL; k++ ) {
    t_become_leader_on( slot[ k ], parent[ k ] );
    FD_TEST( tctx->yucacl_in_window==win[ k ] );
    t_execle_done( 0UL ); t_execle_done( 1UL );
    t_batch( (uint)( 1UL+k ), 1, slot[ k ], 1, 1, 10UL*( 1UL+k ), w_a );
    ulong cnt;
    for( ulong j=0UL; j<4UL && !tctx->yucacl_scheduled_cnt; j++ ) t_credit();
    FD_TEST( t_microblock( 0UL, &cnt ) || t_microblock( 1UL, &cnt ) );
    FD_TEST( t_hist_cnt( tctx->yucacl_first_schedule_delay )==k+1UL );
    if( win[ k ] ) {
      win_cnt++;
      win_sum += (ulong)( tctx->yucacl_first_schedule_ns-tctx->yucacl_became_leader_ns );
    }
    FD_TEST( t_hist_cnt( tctx->yucacl_window_first_schedule_delay )==win_cnt );
    FD_TEST( fd_histf_sum( tctx->yucacl_window_first_schedule_delay )==win_sum );
    t_execle_done( 0UL ); t_execle_done( 1UL );
    tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
    t_credit(); /* the slot closes */
    FD_TEST( tctx->leader_slot==ULONG_MAX );
  }
  FD_TEST( win_cnt==1UL );
  pack_tile_yucacl_metrics_write( tctx );
  FD_TEST( FD_MHIST_SUM( PACK, YUCACL_WINDOW_FIRST_SCHEDULE_DELAY_NANOS )==win_sum );
  FD_TEST( FD_MHIST_SUM( PACK, YUCACL_FIRST_SCHEDULE_DELAY_NANOS )==fd_histf_sum( tctx->yucacl_first_schedule_delay ) );
}

/* The crank in client mode, with the bundle tile: before the head batch
   runs, an initializer naming the builder the block engine last
   reported; Pending holds the batches, Ready lets them go, and so does
   Failed (the builder's block does not wait on tips); a hand-back
   before it ran deletes it and restores the tip config; without a
   report none, and the batches wait for one. */

static void
t_crank_enable( void ) {
  static uchar const tdp[ 32 ] = { 1 }, tpp[ 32 ] = { 2 }, auth[ 32 ] = { 3 };
  tctx->crank->enabled = 1;
  memset( tctx->crank->identity_pubkey->b, 0x11, 32UL );
  memset( tctx->crank->vote_pubkey->b,     0x22, 32UL );
  FD_TEST( fd_bundle_crank_gen_init( tctx->crank->gen, (fd_acct_addr_t const *)tdp, (fd_acct_addr_t const *)tpp,
                                     (fd_acct_addr_t const *)tctx->crank->vote_pubkey->b, (fd_acct_addr_t const *)auth, "balanced", 0UL ) );
}

static void
t_rebate_ib( int ib_result ) {
  fd_pack_rebate_t rebate[1] = {{ .ib_result = ib_result }};
  fd_pack_rebate_cus( tctx->pack, rebate );
}

static int
t_is_ib( fd_txn_e_t const * mb ) {
  return !!(mb->txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE);
}

static void
test_tile_crank_client( void ) {
  tile_new();
  t_crank_enable();
  static fd_yucacl_fee_t fee;
  memset( &fee, 0, sizeof(fee) );
  tctx->yucacl_fee = &fee;
  uchar pk[ 32 ];
  for( ulong i=0UL; i<32UL; i++ ) pk[ i ] = (uchar)( 0x40+i );
  fd_yucacl_fee_write( &fee, pk, 5UL, fd_log_wallclock()+(long)60e9 );
  static char const * w_a[1] = { "A" };
  static char const * w_b[1] = { "B" };
  ulong cnt;
  fd_txn_e_t const * mb;

  t_own( 1 );
  t_become_leader( 10UL );

  /* The initializer first, alone; then the batch waits while Pending */
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==1UL && t_is_ib( mb ) && mb->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BUNDLE );
  FD_TEST( tctx->crank->metrics[ 1 ]==1UL && tctx->yucacl_crank_builder[ FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_V_BLOCK_ENGINE_IDX ]==1UL );
  FD_TEST( fd_memeq( tctx->crank->prev_config->block_builder->b, pk, 32UL ) );
  t_execle_done( 0UL );
  for( ulong k=0UL; k<4UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) && tctx->yucacl_work_cnt==1UL && !tctx->yucacl_scheduled_cnt );

  /* Ready: the batch goes, no second initializer */
  t_rebate_ib( 1 );
  t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==1U );
  FD_TEST( tctx->crank->metrics[ 1 ]==1UL );
  t_execle_done( 0UL );

  /* Next slot: the tips again from the bank; the initializer fails and
     the batch goes anyway */
  t_become_leader( 11UL );
  for( ulong k=0UL; k<2UL; k++ ) t_credit();
  t_batch( 2U, 1, 11UL, 1, 1, 20UL, w_b );
  t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && t_is_ib( mb ) && tctx->crank->metrics[ 1 ]==2UL );
  t_execle_done( 0UL );
  t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
  t_rebate_ib( -1 );
  t_credit();
  mb = t_microblock( 0UL, &cnt );
  if( !mb ) mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==2U );
  t_execle_done( 0UL ); t_execle_done( 1UL );

  /* Next slot: the execles busy (nothing pack schedules in client mode
     but a batch can fill them, so as with a microblock each in flight),
     the initializer queued but not scheduled; the hand-back deletes it
     and the tip config is as before it */
  t_become_leader( 12UL );
  for( ulong k=0UL; k<2UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
  tctx->execle_idle_bitset  = 0UL;
  tctx->execle_expect[ 0 ]  = tctx->execle_expect[ 1 ] = 0UL;
  t_execle_current[ 0 ]     = t_execle_current[ 1 ]    = ULONG_MAX; /* busy until done */
  fd_bundle_crank_tip_payment_config_t before = *tctx->crank->prev_config;
  t_batch( 3U, 1, 12UL, 1, 1, 30UL, w_a );
  t_credit();
  FD_TEST( tctx->crank->metrics[ 1 ]==3UL && tctx->crank->ib_inserted && tctx->yucacl_ib_associated );
  FD_TEST( fd_pack_contains_initializer_bundle( tctx->pack, (fd_ed25519_sig_t const *)tctx->crank->last_sig, 1 ) );
  FD_TEST( !fd_memeq( tctx->crank->prev_config, &before, sizeof(before) ) );
  t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING;
  t_gen    = (2UL<<1)|1UL;
  t_credit();
  FD_TEST( t_gen==(2UL<<1) && !tctx->crank->ib_inserted && !tctx->yucacl_ib_associated );
  FD_TEST( !fd_pack_contains_initializer_bundle( tctx->pack, (fd_ed25519_sig_t const *)tctx->crank->last_sig, 1 ) );
  FD_TEST( fd_memeq( tctx->crank->prev_config, &before, sizeof(before) ) );
  FD_TEST( !fd_pack_avail_txn_cnt( tctx->pack ) && !tctx->yucacl_work_cnt );

  /* No report (the yucacl tile gives no builder the block before one,
     so only a read the bundle tile kept tearing gets here): no
     initializer, the batch waits; the report comes, the crank goes */
  t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE;
  t_execle_done( 0UL ); t_execle_done( 1UL );
  memset( &fee, 0, sizeof(fee) );
  memset( tctx->yucacl_fee_meta, 0, sizeof(tctx->yucacl_fee_meta) );
  t_become_leader( 13UL );
  for( ulong k=0UL; k<2UL; k++ ) t_credit();
  t_batch( 4U, 2, 13UL, 1, 1, 40UL, w_a );
  for( ulong k=0UL; k<3UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) && pack_tile_yucacl_pending_cnt( tctx )==1UL );
  FD_TEST( tctx->crank->metrics[ 1 ]==3UL && tctx->yucacl_crank_builder[ FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_V_UNAVAILABLE_IDX ]>=1UL );
  fd_yucacl_fee_write( &fee, pk, 5UL, fd_log_wallclock()+(long)60e9 );
  t_credit();
  FD_TEST( tctx->crank->metrics[ 1 ]==4UL && tctx->crank->ib_inserted && tctx->yucacl_ib_associated );
  tctx->crank->enabled = 0;
}

/* A head that waits on a batch in flight: the crank, up to date, is not
   checked again on every credit, until the block engine reports a new
   builder (then an initializer names it) */

static void
test_tile_crank_blocked_head( void ) {
  tile_new();
  t_crank_enable();
  static fd_yucacl_fee_t fee;
  memset( &fee, 0, sizeof(fee) );
  tctx->yucacl_fee = &fee;
  uchar pk[ 32 ];
  for( ulong i=0UL; i<32UL; i++ ) pk[ i ] = (uchar)( 0x60+i );
  fd_yucacl_fee_write( &fee, pk, 5UL, fd_log_wallclock()+(long)60e9 );
  static char const * w_a[1] = { "A" };
  ulong * builder = tctx->yucacl_crank_builder;
  ulong cnt;
  fd_txn_e_t const * mb;

  t_own( 1 );
  t_become_leader( 10UL );

  /* The initializer, then batch 1 on execle 0, which stays busy */
  t_batch( 1U, 1, 10UL, 1, 1, 10UL, w_a );
  t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && t_is_ib( mb ) );
  t_execle_done( 0UL );
  t_rebate_ib( 1 );
  t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && mb->yucacl.seq_id==1U );

  /* Batch 2 writes A too: the head, ready, waits on batch 1 */
  t_batch( 2U, 1, 10UL, 1, 1, 20UL, w_a );
  ulong up_to_date0 = tctx->crank->metrics[ 0 ];
  ulong checked0    = builder[ FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_V_BLOCK_ENGINE_IDX ];
  for( ulong k=0UL; k<64UL; k++ ) t_credit();
  FD_TEST( tctx->crank->metrics[ 0 ]<=up_to_date0+1UL );
  FD_TEST( builder[ FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_V_BLOCK_ENGINE_IDX ]<=checked0+1UL );
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) && pack_tile_yucacl_pending_cnt( tctx )==1UL );

  /* A new report: the next credit cranks for it, on the idle execle */
  uchar pk2[ 32 ];
  for( ulong i=0UL; i<32UL; i++ ) pk2[ i ] = (uchar)( 0x90+i );
  fd_yucacl_fee_write( &fee, pk2, 6UL, fd_log_wallclock()+(long)60e9 );
  t_credit();
  FD_TEST( tctx->crank->metrics[ 1 ]==2UL && fd_memeq( tctx->crank->prev_config->block_builder->b, pk2, 32UL ) );
  mb = t_microblock( 1UL, &cnt );
  FD_TEST( mb && t_is_ib( mb ) );

  /* Batch 1 and the initializer done: batch 2 runs */
  t_execle_done( 0UL ); t_execle_done( 1UL );
  t_rebate_ib( 1 );
  for( ulong k=0UL; k<2UL; k++ ) t_credit(); /* a credit polls one busy execle */
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==2U );
  FD_TEST( tctx->crank->metrics[ 1 ]==2UL );
  tctx->crank->enabled = 0;
}

/* A leader slot ends with batches for the next one, pending and half
   assembled: they wait for it (as the yucacl tile takes a batch for a
   later slot), as does one that comes between the slots, and run in it
   in order once its tip crank landed; one for the slot over is
   answered */

static void
test_tile_slot_end_keeps_later( void ) {
  tile_new();
  t_crank_enable();
  static fd_yucacl_fee_t fee;
  memset( &fee, 0, sizeof(fee) );
  tctx->yucacl_fee = &fee;
  uchar pk[ 32 ];
  for( ulong i=0UL; i<32UL; i++ ) pk[ i ] = (uchar)( 0x50+i );
  fd_yucacl_fee_write( &fee, pk, 5UL, fd_log_wallclock()+(long)60e9 );
  static char const * w_a[1] = { "A" };
  ulong * stage = tctx->yucacl_batch;
  ulong cnt;
  fd_txn_e_t const * mb;
  fd_yucacl_result_t const * res;

  t_own( 1 );
  t_become_leader( 10UL );

  /* During 10: batch 1 for 11, and the first member of batch 2 for 11.
     Neither runs in 10, nor gets a crank */
  t_batch( 1U, 1, 11UL, 1, 1, 10UL, w_a );
  t_member( 2U, 5, 1, 11UL, 0, 2, 1, 20UL, "A", 0 );
  for( ulong k=0UL; k<2UL; k++ ) t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) && !tctx->crank->metrics[ 1 ] );

  /* 10 ends by time: 1 stays pending, 2 stays assembled */
  tctx->slot_end_ns = pack_tile_yucacl_now_ns( tctx )-1L;
  t_credit();
  FD_TEST( tctx->leader_slot==ULONG_MAX && !t_result() );
  FD_TEST( pack_tile_yucacl_pending_cnt( tctx )==1UL && stage[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_KEPT_PAST_SLOT_END_IDX ]==1UL );
  FD_TEST( !tctx->yucacl_abandoned[ FD_METRICS_ENUM_YUCACL_ABANDON_V_SLOT_END_IDX ] );
  FD_TEST( !t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_UNSCHEDULED_IDX ) );

  /* Between the slots: 2 is whole, 3 for 11 taken, 4 for 10 answered */
  t_member( 2U, 5, 1, 11UL, 1, 2, 1, 21UL, "A", 0 );
  t_batch( 3U, 1, 11UL, 1, 1, 30UL, w_a );
  t_batch( 4U, 1, 10UL, 1, 1, 40UL, w_a );
  t_credit();
  res = t_result();
  FD_TEST( res && res->seq_id==4U && res->scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT && !t_result() );
  FD_TEST( pack_tile_yucacl_pending_cnt( tctx )==3UL && stage[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_ACCEPTED_IDX ]==3UL );

  /* 11: the batch kept for it is its first insert; its tip crank goes
     first, then 1, 2 and 3 in order (all write A) */
  t_become_leader( 11UL );
  FD_TEST( tctx->yucacl_first_insert_ns );
  for( ulong k=0UL; k<2UL; k++ ) t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==1UL && t_is_ib( mb ) && tctx->crank->metrics[ 1 ]==1UL );
  FD_TEST( fd_memeq( tctx->crank->prev_config->block_builder->b, pk, 32UL ) );
  t_execle_done( 0UL );
  t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
  t_rebate_ib( 1 );
  for( uint seq_id=1U; seq_id<=3U; seq_id++ ) {
    t_credit();
    mb = t_microblock( 0UL, &cnt );
    FD_TEST( mb && mb->yucacl.seq_id==seq_id && cnt==( seq_id==2U ? 2UL : 1UL ) );
    t_execle_done( 0UL );
  }
  FD_TEST( stage[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_SCHEDULED_IDX ]==3UL && !t_result() && !pack_tile_yucacl_pending_cnt( tctx ) );
  tctx->crank->enabled = 0;
}

/* A leader slot ends with batches for a slot more than a leader window
   ahead, pending and half assembled: they are answered with it, and do
   not hold the queue through the next slot.  One a window ahead is
   kept. */

static void
test_tile_slot_end_far_ahead( void ) {
  tile_new();
  static char const * w_a[1] = { "A" };
  ulong * stage = tctx->yucacl_batch;
  ulong cnt;
  fd_txn_e_t const * mb;
  fd_yucacl_result_t const * res;

  t_own( 1 );
  t_become_leader( 10UL );
  t_batch( 1U, 1, 15UL, 1, 1, 10UL, w_a );
  t_member( 2U, 5, 1, 15UL, 0, 2, 1, 20UL, "A", 0 );
  t_credit();
  FD_TEST( !t_microblock( 0UL, &cnt ) && pack_tile_yucacl_pending_cnt( tctx )==1UL );

  /* 10 ends: 1 answered, 2 given up, its last member answers it */
  t_become_leader( 11UL );
  FD_TEST( !stage[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_KEPT_PAST_SLOT_END_IDX ] && !pack_tile_yucacl_pending_cnt( tctx ) );
  FD_TEST( tctx->yucacl_abandoned[ FD_METRICS_ENUM_YUCACL_ABANDON_V_SLOT_END_IDX ]==1UL );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_UNSCHEDULED_IDX )==1UL );
  t_member( 2U, 5, 1, 15UL, 1, 2, 1, 21UL, "A", 0 );
  ulong seen = 0UL;
  for( ulong k=0UL; k<2UL; k++ ) {
    t_credit();
    while( (res = t_result()) ) {
      FD_TEST( res->scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
      seen |= 1UL<<res->seq_id;
    }
  }
  FD_TEST( seen==((1UL<<1)|(1UL<<2)) );

  /* 3, for 11, is not held behind them */
  t_batch( 3U, 1, 11UL, 1, 1, 30UL, w_a );
  t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && cnt==1UL && mb->yucacl.seq_id==3U );
  t_execle_done( 0UL );

  /* 4, for 15, a leader window after 11: kept as 11 ends */
  FD_TEST( 11UL+FD_YUCACL_HOLD_SLOTS_AHEAD==15UL );
  t_batch( 4U, 1, 15UL, 1, 1, 40UL, w_a );
  t_become_leader( 12UL );
  FD_TEST( stage[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_KEPT_PAST_SLOT_END_IDX ]==1UL && pack_tile_yucacl_pending_cnt( tctx )==1UL );
}

/* Without the bundle tile (no crank, no yucacl_fee, as the topology
   leaves pack): the builder's batches run at once in each slot it owns,
   with no initializer, no crank attempted and none counted Unavailable */

static void
test_tile_no_bundle_tile( void ) {
  tile_new();
  FD_TEST( !tctx->crank->enabled && !tctx->yucacl_fee );
  static char const * w_ab[2] = { "A", "B" };
  static char const * w_c [1] = { "C" };
  ulong cnt;
  fd_txn_e_t const * mb;

  t_own( 1 );
  for( ulong slot=10UL; slot<12UL; slot++ ) {
    t_become_leader( slot );
    for( ulong k=0UL; k<2UL; k++ ) t_credit(); /* the previous slot's drain */
    t_batch( (uint)( 2UL*slot ),   1, slot, 2, 1, 100UL*slot,      w_ab );
    t_batch( (uint)( 2UL*slot+1 ), 1, slot, 1, 0, 100UL*slot+50UL, w_c  );
    t_credit();
    mb = t_microblock( 0UL, &cnt );
    FD_TEST( mb && cnt==2UL && !t_is_ib( mb ) && mb->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA && mb->yucacl.seq_id==(uint)( 2UL*slot ) );
    t_credit();
    mb = t_microblock( 1UL, &cnt );
    FD_TEST( mb && cnt==1UL && !t_is_ib( mb ) && mb->yucacl.seq_id==(uint)( 2UL*slot+1 ) );
    FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
    t_execle_done( 0UL ); t_execle_done( 1UL );
    t_executed( 100UL*slot, 1 ); t_executed( 100UL*slot+1UL, 1 ); t_executed( 100UL*slot+50UL, 1 );
    FD_TEST( !tctx->yucacl_work_cnt && !fd_pack_avail_txn_cnt( tctx->pack ) );
  }
  FD_TEST( tctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_SCHEDULED_IDX ]==4UL );
  FD_TEST( tctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_LANDED_IDX    ]==4UL );
  for( ulong i=0UL; i<4UL; i++ ) FD_TEST( !tctx->crank->metrics[ i ] );
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_CNT; i++ ) FD_TEST( !tctx->yucacl_crank_builder[ i ] );
}

/* The property test: a random stream through the pack tile of the
   builder's batches (atomic or not, for this slot, the next or one over,
   a member failed upstream, a local transaction, vote or Block Engine
   bundle member between members, sent again, of a retired generation),
   local transactions, votes, Block Engine bundles (of up to five, their
   members interleaved with the batches', sometimes given up half way),
   execle completions, motor's reports, hand-backs (to stock pack or to the
   next builder), slot changes and blocks running out of microblocks or
   bytes.  After every step:

   - FIFO: the builder's batches are scheduled in the order they came;
   - order: no batch is scheduled before pack answered (published the
     answer of) every batch that came before it and writes an account it
     writes;
   - atomicity: a batch whole, in order, alone in its microblock, an
     atomic one as a bundle;
   - while the builder builds the block, nothing but its batches and
     votes is scheduled; while it does not, none of its batches;
   - a Block Engine bundle goes whole and in the order the bundles came,
     never once the builder took the block after it came (it is deleted
     then);
   - a batch gets at most one answer from pack, none once it ran or was
     retired;
   - the batches pack tracks pending are exactly the batches pack holds,
     and after a hand-back neither holds anything of the old builder;
   - with the execles drained, no batch for this slot stays pending.

   At the end every batch ran, was answered or was retired. */

#define P_BATCH_MAX (16384UL)
#define P_ID_BASE   (1000000UL)
#define P_SGEN      ((ushort)5)

#define P_SENT      (0) /* no outcome yet */
#define P_SCHEDULED (1)
#define P_ANSWERED  (2)
#define P_RETIRED   (3) /* dropped unanswered: a hand-back, or a retired generation */

typedef struct {
  ulong  slot;
  ushort ogen;
  uchar  cnt;
  uchar  atomic;
  uchar  state;
  uchar  reported; /* members motor reported */
  ulong  order;    /* when it came last (a batch sent again goes behind) */
  ulong  id0;      /* signer of the first member: p_id( seq, 0 ), or another batch's */
  uint   writes;   /* bit i: a member sent writes p_acct[ i ] */
} p_batch_t;

static uint      p_batch_cnt;
static uint      p_open[ P_BATCH_MAX ]; /* the P_SENT ones, unordered */
static ulong     p_open_cnt;
static uint      p_ran[ P_BATCH_MAX ];  /* scheduled, not yet all reported */
static ulong     p_ran_cnt;
static ushort    p_gen;                 /* the generation pack acknowledged last */
static ulong     p_next_slot;
static ulong     p_order;
static ulong     p_overtake_cnt;        /* batches scheduled ahead of an earlier one of their slot */
static ulong     p_local_id;
static ulong     p_vote_id;
static ulong     p_sched_cnt;
static ulong     p_answer_cnt;
static ulong     p_retire_cnt;
static ulong     p_handback_cnt;
static ulong     p_local_sched_cnt;
static ulong     p_vote_sched_cnt;
static uint      p_ord;                 /* the answer number pack gives next */

/* The Block Engine bundles: bundle i's member j is signer
   P_BE_BASE+8i+j, bundle id i+1 */

#define P_BE_BASE (3000000UL)
#define P_BE_MAX  (16384UL)

typedef struct {
  uchar cnt;
  uchar done;      /* its last member sent */
  uchar scheduled;
  ulong takeovers; /* p_takeovers once its last member was sent */
} p_be_t;

static p_be_t p_be[ P_BE_MAX ];
static ulong  p_be_cnt;      /* bundles started */
static ulong  p_be_sent;     /* members of the last one sent */
static ulong  p_be_last;     /* 1+the last one scheduled, 0 if none */
static ulong  p_takeovers;   /* the times pack saw the builder take the block */
static int    p_last_override;
static ulong  p_open_slot;   /* the leader slot p_become_leader opened last ... */
static int    p_open_owned;  /* ... in client mode */
static ulong  p_be_sched_cnt;

/* The block's limits before the builder's block ran out of room, put
   back once pack packs it again: upstream defers a stock bundle that
   does not fit, which reorders the Block Engine's bundles */

static fd_pack_limits_t p_lim[1];
static int              p_squeezed;


/* The local transactions, ids from P_LOCAL_BASE: pack keeps those
   sent while the builder built the block for a slot it packs itself, so
   any runs only in stock mode (p_read) */

#define P_LOCAL_BASE (10000UL)

static void
p_local( char const * writes ) {
  t_local( p_local_id++, writes );
}

static ulong p_id( uint seq, ulong j ) { return P_ID_BASE + (ulong)seq*8UL + j; }

static p_batch_t p_batch[ P_BATCH_MAX ];

/* p_member_id: the signer of member j of batch seq */

static ulong p_member_id( uint seq, ulong j ) { return j ? p_id( seq, j ) : p_batch[ seq ].id0; }

static void
p_close( uint  seq,
         uchar state ) {
  FD_TEST( p_batch[ seq ].state==P_SENT );
  p_batch[ seq ].state = state;
  for( ulong i=0UL; i<p_open_cnt; i++ ) {
    if( p_open[ i ]==seq ) { p_open[ i ] = p_open[ --p_open_cnt ]; return; }
  }
  FD_LOG_ERR(( "batch %u not open", seq ));
}

/* p_sig0 returns the first signature of batch seq */

static fd_ed25519_sig_t const *
p_sig0( uint         seq,
        fd_txn_p_t * txnp ) {
  make_txn( txnp, p_batch[ seq ].id0, 10000U, 1.0, "", "" );
  return (fd_ed25519_sig_t const *)(void const *)( txnp->payload+1UL );
}

/* p_read takes what pack published: microblocks and results */

static void
p_read( void ) {
  /* Results first: pack publishes a credit's result before its
     microblock */
  fd_yucacl_result_t const * res;
  while( (res = t_result()) ) {
    FD_TEST( res->seq_id<p_batch_cnt && res->scheduler_gen==P_SGEN );
    p_batch_t * b = &p_batch[ res->seq_id ];
    if( FD_UNLIKELY( b->state!=P_SENT ) ) FD_LOG_ERR(( "batch %u answered in state %u", res->seq_id, b->state ));
    FD_TEST( res->slot==b->slot && res->txn_cnt==b->cnt );
    FD_TEST( res->ord==p_ord++ ); /* numbered as published */
    p_close( res->seq_id, P_ANSWERED );
    p_answer_cnt++;
  }
  for( ulong i=0UL; i<2UL; i++ ) {
    ulong cnt;
    fd_txn_e_t const * mb;
    while( (mb = t_microblock( i, &cnt )) ) {
      FD_TEST( cnt>=1UL );
      if( mb[ 0 ].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA ) {
        FD_TEST( tctx->yucacl_override );
        uint seq = mb[ 0 ].yucacl.seq_id;
        FD_TEST( seq<p_batch_cnt );
        p_batch_t * b = &p_batch[ seq ];
        if( FD_UNLIKELY( b->state!=P_SENT ) ) FD_LOG_ERR(( "batch %u scheduled in state %u", seq, b->state ));
        FD_TEST( cnt==b->cnt );
        FD_TEST( b->ogen==p_gen && b->slot==tctx->leader_slot );
        /* Ahead of an earlier batch only if that one is of this
           generation and slot and they share no account */
        int ahead = 0;
        for( ulong k=0UL; k<p_open_cnt; k++ ) {
          p_batch_t const * a = &p_batch[ p_open[ k ] ];
          if( p_open[ k ]==seq || a->order>b->order || a->ogen!=p_gen ) continue;
          if( FD_UNLIKELY( a->writes & b->writes ) ) {
            FD_LOG_ERR(( "order: batch %u scheduled before batch %u, earlier on its accounts, was answered", seq, p_open[ k ] ));
          }
          if( FD_UNLIKELY( a->slot>b->slot ) ) FD_LOG_ERR(( "batch %u scheduled ahead of batch %u, held for slot %lu", seq, p_open[ k ], a->slot ));
          ahead = 1;
        }
        p_overtake_cnt += (ulong)ahead;
        FD_TEST( mb[ 0 ].yucacl.ord==p_ord++ ); /* in the same sequence as the answers, before the microblock went out */
        for( ulong j=0UL; j<cnt; j++ ) {
          FD_TEST( mb[ j ].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA );
          FD_TEST( sig_id( mb+j )==p_member_id( seq, j ) );
          FD_TEST( mb[ j ].yucacl.seq_id==seq && mb[ j ].yucacl.scheduler_gen==P_SGEN && mb[ j ].yucacl.batch_idx==j );
          if( FD_UNLIKELY( mb[ j ].yucacl.revert_on_error!=b->atomic ) ) FD_LOG_ERR(( "batch %u member %lu revert_on_error %u, sent %u (cnt %lu)", seq, j, mb[ j ].yucacl.revert_on_error, b->atomic, cnt ));
          FD_TEST( !!(mb[ j ].txnp->flags & FD_TXN_P_FLAGS_BUNDLE)==b->atomic );
        }
        p_close( seq, P_SCHEDULED );
        p_ran[ p_ran_cnt++ ] = seq;
        p_sched_cnt++;
      } else if( mb[ 0 ].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BUNDLE && sig_id( mb )>=P_BE_BASE ) {
        ulong i = ( sig_id( mb )-P_BE_BASE )/8UL;
        FD_TEST( i<p_be_cnt && sig_id( mb )==P_BE_BASE+8UL*i );
        p_be_t * b = &p_be[ i ];
        FD_TEST( b->done && !b->scheduled && cnt==b->cnt );
        for( ulong j=0UL; j<cnt; j++ ) FD_TEST( sig_id( mb+j )==P_BE_BASE+8UL*i+j && (mb[ j ].txnp->flags & FD_TXN_P_FLAGS_BUNDLE) );
        if( FD_UNLIKELY( tctx->yucacl_override ) ) FD_LOG_ERR(( "Block Engine bundle %lu scheduled while the builder builds the block", i ));
        if( FD_UNLIKELY( b->takeovers!=p_takeovers ) ) FD_LOG_ERR(( "Block Engine bundle %lu scheduled after a takeover", i ));
        if( FD_UNLIKELY( i+1UL<=p_be_last ) ) FD_LOG_ERR(( "Block Engine bundle %lu scheduled after %lu", i, p_be_last-1UL ));
        p_be_last    = i+1UL;
        b->scheduled = 1;
        p_be_sched_cnt++;
      } else {
        for( ulong j=0UL; j<cnt; j++ ) {
          FD_TEST( mb[ j ].txnp->source_tpu!=FD_TXN_M_TPU_SOURCE_YUCA );
          int vote = mb[ j ].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_GOSSIP; /* t_vote's */
          if( FD_UNLIKELY( tctx->yucacl_override ) ) FD_LOG_ERR(( "a local transaction scheduled while the builder builds the block" ));
          p_vote_sched_cnt  += !!vote;
          p_local_sched_cnt += !vote;
        }
      }
    }
  }
  if( tctx->yucacl_override && !p_last_override ) p_takeovers++;
  p_last_override = tctx->yucacl_override;
  if( p_squeezed && !tctx->yucacl_override ) {
    fd_pack_set_block_limits( tctx->pack, p_lim );
    p_squeezed = 0;
  }
  /* A slot pack opened with the block its own stays so to its end */
  if( FD_UNLIKELY( tctx->yucacl_override && tctx->leader_slot!=ULONG_MAX && tctx->leader_slot==p_open_slot && !p_open_owned ) ) {
    FD_LOG_ERR(( "the builder took slot %lu, which pack opened with the block its own", p_open_slot ));
  }
}

/* p_check: the tracked batches and pack agree */

static void
p_check( void ) {
  fd_pack_ctx_t * ctx = tctx;
  FD_TEST( ctx->yucacl_scheduled_cnt<=ctx->yucacl_work_cnt && ctx->yucacl_work_cnt<=ctx->yucacl_work_max );
  FD_TEST( pack_yucacl_work_pool_free( ctx->yucacl_work )==ctx->yucacl_work_max-ctx->yucacl_work_cnt );
  ulong seen[ 2 ] = { 0UL, 0UL };
  for( int scheduled=0; scheduled<2; scheduled++ ) {
    pack_yucacl_work_dlist_t const * list = scheduled ? ctx->yucacl_scheduled : ctx->yucacl_pending;
    for( ulong w = pack_yucacl_work_dlist_iter_fwd_init( list, ctx->yucacl_work );
         !pack_yucacl_work_dlist_iter_done( w, list, ctx->yucacl_work );
         w = pack_yucacl_work_dlist_iter_fwd_next( w, list, ctx->yucacl_work ) ) {
      FD_TEST( ++seen[ scheduled ]<=ctx->yucacl_work_cnt );
      pack_yucacl_work_t const * work = &ctx->yucacl_work[ w ];
      FD_TEST( work->scheduled==scheduled );
      FD_TEST( work->seq_id<p_batch_cnt && work->txn_cnt==p_batch[ work->seq_id ].cnt );
      for( ulong j=0UL; j<work->txn_cnt; j++ ) {
        if( !(work->indexed_mask & (1U<<j)) ) { FD_TEST( scheduled ); continue; }
        uchar m = UCHAR_MAX;
        FD_TEST( pack_tile_yucacl_work_find( ctx, work->sig[ j ], scheduled, &m )==w && m==j );
      }
      if( scheduled ) continue;
      FD_TEST( work->indexed_mask==(uchar)((1U<<work->txn_cnt)-1U) );
      FD_TEST( p_batch[ work->seq_id ].state==P_SENT && p_batch[ work->seq_id ].ogen==ctx->yucacl_ownership_gen );
      FD_TEST( fd_pack_contains_yucacl_bundle( ctx->pack, (fd_ed25519_sig_t const *)(void const *)work->sig[ 0 ], work->seq_id, work->scheduler_gen, 1 ) );
    }
  }
  FD_TEST( seen[ 1 ]==ctx->yucacl_scheduled_cnt && seen[ 0 ]+seen[ 1 ]==ctx->yucacl_work_cnt );
  for( ulong i=0UL; i<p_open_cnt; i++ ) {
    uint seq = p_open[ i ];
    fd_txn_p_t txnp[1];
    fd_ed25519_sig_t const * sig0 = p_sig0( seq, txnp );
    if( !fd_pack_contains_yucacl_bundle( ctx->pack, sig0, seq, P_SGEN, 1 ) ) continue;
    ulong w = pack_tile_yucacl_work_find( ctx, sig0, 0, NULL );
    if( FD_UNLIKELY( w==ULONG_MAX ) ) FD_LOG_ERR(( "batch %u is in pack but not tracked", seq ));
  }
}

static void
p_credit( void ) {
  t_credit();
  p_read();
  p_check();
}

static void
p_report( fd_rng_t * rng,
          int        all ) {
  for( ulong i=0UL; i<p_ran_cnt; ) {
    if( !all && fd_rng_uint_roll( rng, 3U ) ) { i++; continue; }
    uint seq = p_ran[ i ];
    p_batch_t * b = &p_batch[ seq ];
    int landed = all || fd_rng_uint_roll( rng, 4U );
    t_executed( p_member_id( seq, b->reported ), landed );
    p_read();
    p_check();
    if( ++b->reported==b->cnt ) p_ran[ i ] = p_ran[ --p_ran_cnt ];
    else                         i++;
  }
}

static void p_handback( fd_rng_t * rng );
static void p_become_leader( void );

/* p_be_step sends the next member of the Block Engine bundle being
   sent, or starts a new one (sometimes giving up the one being sent) */

static void
p_be_step( fd_rng_t * rng ) {
  p_be_t * b = p_be_cnt ? &p_be[ p_be_cnt-1UL ] : NULL;
  if( !b || b->done || !fd_rng_uint_roll( rng, 30U ) ) {
    FD_TEST( p_be_cnt<P_BE_MAX );
    b  = &p_be[ p_be_cnt++ ];
    uint r = fd_rng_uint_roll( rng, 8U );
    *b = (p_be_t){ .cnt = (uchar)( r<4U ? 1U : r<6U ? 2U : 3U+fd_rng_uint_roll( rng, 3U ) ) };
    p_be_sent = 0UL;
  }
  ulong i = p_be_cnt-1UL;
  t_be_member( i+1UL, b->cnt, p_be_sent, P_BE_BASE+8UL*i+p_be_sent, p_acct[ fd_rng_uint_roll( rng, 8U ) ] );
  if( ++p_be_sent==b->cnt ) {
    b->done      = 1;
    b->takeovers = p_takeovers;
  }
}

/* p_send_batch sends a batch of the builder for slot in generation
   ogen: sometimes a member failed upstream, or an account twice (pack
   refuses it), or its last members lost; between members sometimes a
   vote or a local transaction, a credit, the slot's end or a hand-back */

static void
p_send_batch( fd_rng_t * rng,
              ulong      slot,
              ushort     ogen ) {
  FD_TEST( p_batch_cnt<P_BATCH_MAX );
  uint  seq    = p_batch_cnt++;
  int   atomic = !!fd_rng_uint_roll( rng, 4U );
  uchar cnt    = atomic ? (uchar)( 1U+fd_rng_uint_roll( rng, 5U ) ) : (uchar)1;
  int   fail   = !fd_rng_uint_roll( rng, 24U ) ? (int)fd_rng_uint_roll( rng, cnt ) : -1;
  int   twice  = !fd_rng_uint_roll( rng, 40U ) ? (int)fd_rng_uint_roll( rng, cnt ) : -1;
  uchar sent   = ( cnt>1U && !fd_rng_uint_roll( rng, 40U ) ) ? (uchar)( 1U+fd_rng_uint_roll( rng, cnt-1U ) ) : cnt;
  p_batch[ seq ] = (p_batch_t){ .slot = slot, .ogen = ogen, .cnt = cnt, .atomic = (uchar)atomic, .state = P_SENT, .order = p_order++, .id0 = p_id( seq, 0UL ) };
  p_open[ p_open_cnt++ ] = seq;
  for( uchar j=0; j<sent; j++ ) {
    uint a = (int)j==twice ? 0U : fd_rng_uint_roll( rng, 6U );
    p_batch[ seq ].writes |= 1U<<a;
    t_member( seq, P_SGEN, ogen, slot, j, cnt, atomic, p_id( seq, j ), (int)j==twice ? "AA" : p_acct[ a ], (int)j==fail );
    p_read();
    if( j+1U<cnt ) {
      uint r = fd_rng_uint_roll( rng, 240U );
      if     ( r<15U ) t_vote ( (p_vote_id++)%1500UL );
      else if( r<30U ) p_local( p_acct[ fd_rng_uint_roll( rng, 8U ) ] );
      else if( r<36U ) p_be_step( rng );
      else if( r<70U ) p_credit();
      else if( r<76U && tctx->leader_slot!=ULONG_MAX ) { tctx->slot_end_ns = 0L; p_credit(); }
      else if( r<80U ) p_become_leader();
      else if( r<84U ) p_handback( rng );
    }
  }
  /* What the yucacl tile hands pack in a retired generation goes
     without an answer */
  if( ogen!=tctx->yucacl_ownership_gen && p_batch[ seq ].state==P_SENT ) {
    p_close( seq, P_RETIRED );
    p_retire_cnt++;
  }
  p_read();
  p_check();
}

/* p_drain_results publishes what pack still queues */

static void
p_drain_results( void ) {
  while( pack_tile_yucacl_drain_results( tctx, tstem, 1UL ) ) p_read();
}

/* p_handback: the builder stops building (fd_yucacl_block_release): a
   new generation, acknowledged once pack retired the old one's pending
   batches; then the block back with pack, or on to the next builder */

static void
p_handback( fd_rng_t * rng ) {
  p_drain_results();
  ushort old = p_gen;
  p_gen = (ushort)( p_gen+1U );
  if( t_status ) t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING;
  t_gen = ((ulong)p_gen<<1)|1UL;
  p_credit();
  FD_TEST( t_gen==((ulong)p_gen<<1) && tctx->yucacl_ownership_gen==p_gen );
  FD_TEST( !pack_tile_yucacl_pending_cnt( tctx ) && !tctx->yucacl_cur->is_yucacl );
  for( ulong i=0UL; i<p_open_cnt; ) {
    uint seq = p_open[ i ];
    if( p_batch[ seq ].ogen!=old ) { i++; continue; }
    fd_txn_p_t txnp[1];
    FD_TEST( !fd_pack_contains_yucacl_bundle( tctx->pack, p_sig0( seq, txnp ), 0U, 0, 0 ) );
    p_close( seq, P_RETIRED ); /* swaps the last open one in */
    p_retire_cnt++;
  }
  t_status = fd_rng_uint_roll( rng, 2U ) ? 0UL : FD_YUCACL_STATUS_OVERRIDE_ACTIVE;
  p_handback_cnt++;
}

/* p_settle drains the execles: then no batch for this slot is left
   pending (a batch for a later slot holds those behind it) */

static void
p_settle( fd_rng_t * rng ) {
  for( ulong k=0UL; k<64UL; k++ ) {
    t_execle_done( 0UL ); t_execle_done( 1UL );
    p_credit();
    p_report( rng, 1 );
  }
  if( !tctx->yucacl_override || tctx->leader_slot==ULONG_MAX || tctx->drain_execle ) return;
  ulong hint;
  fd_txn_e_t const * cand = fd_pack_peek_bundle_candidate( tctx->pack, 1, &hint );
  if( !cand ) return;
  FD_TEST( cand->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA );
  p_batch_t const * b = &p_batch[ cand->yucacl.seq_id ];
  if( FD_UNLIKELY( b->slot<=tctx->leader_slot ) ) FD_LOG_ERR(( "batch %u for slot %lu stays pending in slot %lu", cand->yucacl.seq_id, b->slot, tctx->leader_slot ));
}

static void
p_become_leader( void ) {
  t_become_leader( p_next_slot++ );
  p_open_slot  = tctx->leader_slot;
  p_open_owned = tctx->yucacl_override;
  fd_pack_set_initializer_bundles_ready( tctx->pack ); /* no crank here */
  p_read();
  p_check();
}

static void
test_tile_property( uint  seed,
                    ulong step_cnt ) {
  tile_new();
  t_answered_track = 0;
  fd_rng_t _prng[1];
  fd_rng_t * rng = fd_rng_join( fd_rng_new( _prng, seed, 0UL ) );
  p_batch_cnt = 0U; p_open_cnt = 0UL; p_ran_cnt = 0UL; p_overtake_cnt = 0UL; p_order = 0UL;
  p_gen = 0; p_next_slot = 100UL; p_local_id = P_LOCAL_BASE; p_vote_id = 0UL;
  p_be_cnt = 0UL; p_be_sent = 0UL; p_be_last = 0UL; p_takeovers = 0UL; p_last_override = 0; p_be_sched_cnt = 0UL;
  p_open_slot = ULONG_MAX; p_open_owned = 0; p_squeezed = 0; p_ord = tctx->yucacl_ord;
  p_sched_cnt = 0UL; p_answer_cnt = 0UL; p_retire_cnt = 0UL; p_handback_cnt = 0UL; p_local_sched_cnt = 0UL; p_vote_sched_cnt = 0UL;

  for( ulong step=0UL; step<step_cnt; step++ ) {
    uint  r     = fd_rng_uint_roll( rng, 1000U );
    int   owned = !!( t_status & FD_YUCACL_STATUS_OVERRIDE_ACTIVE );
    ulong slot  = tctx->leader_slot;
    if( r<250U ) {
      /* A batch, while the builder builds: for this slot, sometimes the
         next or one over, sometimes of the retired generation.  The
         builder takes the block back now and then. */
      if( !owned ) {
        if( !fd_rng_uint_roll( rng, 6U ) ) t_status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE;
        continue;
      }
      ulong target = slot==ULONG_MAX ? p_next_slot : slot;
      uint  t      = fd_rng_uint_roll( rng, 16U );
      if( t==0U ) target = target+1UL;
      if( t==1U ) target = target-1UL;
      ushort ogen = ( p_gen && !fd_rng_uint_roll( rng, 32U ) ) ? (ushort)( p_gen-1U ) : p_gen;
      p_send_batch( rng, target, ogen );
    } else if( r<280U ) {
      /* One transaction batch sent again while pending (replaced, and
         behind the others), or another led by its signature (refused) */
      p_drain_results();
      if( !p_open_cnt || !owned ) continue;
      uint seq = p_open[ fd_rng_uint_roll( rng, (uint)p_open_cnt ) ];
      p_batch_t * b = &p_batch[ seq ];
      if( b->ogen!=p_gen || b->cnt!=1U ) continue;
      if( fd_rng_uint_roll( rng, 2U ) ) {
        b->order  = p_order++;
        b->writes = 1U;
        t_member( seq, P_SGEN, b->ogen, b->slot, 0, 1, b->atomic, b->id0, "A", 0 );
      } else {
        FD_TEST( p_batch_cnt<P_BATCH_MAX );
        uint dup = p_batch_cnt++;
        p_batch[ dup ] = (p_batch_t){ .slot = b->slot, .ogen = p_gen, .cnt = 1, .atomic = 1, .state = P_SENT, .order = p_order++, .id0 = b->id0, .writes = 1U };
        p_open[ p_open_cnt++ ] = dup;
        t_member( dup, P_SGEN, p_gen, b->slot, 0, 1, 1, b->id0, "A", 0 );
      }
      p_read(); p_check();
    } else if( r<330U ) {
      p_local( p_acct[ fd_rng_uint_roll( rng, 8U ) ] );
      p_read(); p_check();
    } else if( r<360U ) {
      t_vote( (p_vote_id++)%1500UL );
      p_read(); p_check();
    } else if( r<380U ) {
      p_be_step( rng );
      p_read(); p_check();
    } else if( r<680U ) {
      uint e = fd_rng_uint_roll( rng, 4U );
      if( e<2U ) t_execle_done( e );
      if( e==2U ) { t_execle_done( 0UL ); t_execle_done( 1UL ); }
      p_credit();
    } else if( r<760U ) {
      p_report( rng, 0 );
    } else if( r<770U ) {
      /* A member of a pending batch lands elsewhere */
      p_drain_results();
      if( !p_open_cnt ) continue;
      uint seq = p_open[ fd_rng_uint_roll( rng, (uint)p_open_cnt ) ];
      t_executed( p_member_id( seq, fd_rng_uint_roll( rng, p_batch[ seq ].cnt ) ), 1 );
      p_read(); p_check();
    } else if( r<790U ) {
      /* The slot ends on time, or the next one starts (the switch) */
      if( slot!=ULONG_MAX && fd_rng_uint_roll( rng, 2U ) ) {
        tctx->slot_end_ns = 0L;
        p_credit();
        FD_TEST( tctx->leader_slot==ULONG_MAX );
      } else {
        p_become_leader();
      }
    } else if( r<805U ) {
      if( slot==ULONG_MAX ) p_become_leader();
    } else if( r<813U ) {
      p_handback( rng );
    } else if( r<823U ) {
      p_settle( rng );
    } else if( r<826U ) {
      /* A flood of local transactions fills pack */
      for( ulong k=0UL; k<DEPTH+16UL; k++ ) p_local( p_acct[ fd_rng_uint_roll( rng, 8U ) ] );
      p_read(); p_check();
    } else if( r<829U ) {
      /* A flood of Block Engine bundles past pack's bundle cap */
      for( ulong k=0UL; k<DEPTH/2UL; k++ ) p_be_step( rng );
      p_read(); p_check();
    } else if( r<835U ) {
      /* The builder's block runs out of room: of microblocks, which
         nothing gives back, or of bytes, which the microblocks in
         flight hold */
      if( slot==ULONG_MAX || !tctx->yucacl_override ) continue;
      fd_pack_limits_usage_t usage[1];
      fd_pack_limits_t       lim[1];
      fd_pack_get_block_limits( tctx->pack, usage, lim );
      if( !p_squeezed ) *p_lim = *lim;
      p_squeezed = 1;
      if( fd_rng_uint_roll( rng, 2U ) ) lim->max_microblocks_per_block = usage->microblocks      + fd_rng_uint_roll( rng, 4U );
      else                              lim->max_data_bytes_per_block  = usage->block_data_bytes + fd_rng_uint_roll( rng, 2048U );
      fd_pack_set_block_limits( tctx->pack, lim );
      p_credit();
    } else {
      p_credit();
    }
  }

  /* The end: the slot over, then a slot after every batch's */
  p_settle( rng );
  if( tctx->leader_slot!=ULONG_MAX ) { tctx->slot_end_ns = 0L; p_credit(); }
  p_next_slot += 4UL;
  p_become_leader();
  for( ulong k=0UL; k<4UL; k++ ) p_settle( rng );
  /* A batch whose last members were lost is answered when the next one
     starts */
  if( t_status & FD_YUCACL_STATUS_OVERRIDE_ACTIVE ) {
    FD_TEST( p_batch_cnt<P_BATCH_MAX );
    uint seq = p_batch_cnt++;
    p_batch[ seq ] = (p_batch_t){ .slot = 1UL, .ogen = p_gen, .cnt = 1, .atomic = 1, .state = P_SENT, .order = p_order++, .id0 = p_id( seq, 0UL ), .writes = 1U };
    p_open[ p_open_cnt++ ] = seq;
    t_member( seq, P_SGEN, p_gen, 1UL, 0, 1, 1, p_id( seq, 0UL ), "A", 0 );
    p_read();
  }
  p_drain_results();
  for( ulong i=0UL; i<p_open_cnt; i++ ) {
    p_batch_t const * b = &p_batch[ p_open[ i ] ];
    FD_LOG_WARNING(( "batch %u (slot %lu, gen %u, %u transactions) has no outcome", p_open[ i ], b->slot, b->ogen, b->cnt ));
  }
  FD_TEST( !p_open_cnt );
  FD_TEST( !pack_tile_yucacl_pending_cnt( tctx ) );

  FD_LOG_NOTICE(( "property seed %u: %lu steps, %u batches: %lu ran (%lu ahead of an earlier one), %lu answered by pack, %lu retired; %lu hand-backs; %lu local and %lu votes scheduled",
                  seed, step_cnt, p_batch_cnt, p_sched_cnt, p_overtake_cnt, p_answer_cnt, p_retire_cnt, p_handback_cnt, p_local_sched_cnt, p_vote_sched_cnt ));
  FD_TEST( p_overtake_cnt && p_overtake_cnt==tctx->yucacl_overtake[ FD_METRICS_ENUM_YUCACL_OVERTAKE_V_RAN_IDX ] );
  ulong const * be = fd_pack_yucacl_be_bundle_metrics( tctx->pack );
  FD_LOG_NOTICE(( "property seed %u: %lu Block Engine bundles, %lu scheduled; %lu takeovers (%lu slots one waited for): kept %lu, scheduled after hand-back %lu, deleted at takeover %lu, evicted for a batch %lu",
                  seed, p_be_cnt, p_be_sched_cnt, p_takeovers, tctx->yucacl_takeover_deferred, be[ BE_KEPT ], be[ BE_HANDBACK ], be[ BE_TAKEOVER ], be[ BE_EVICTED ] ));
  FD_TEST( tctx->yucacl_takeover_deferred );
  ulong const * d = tctx->yucacl_dropped;
  FD_LOG_NOTICE(( "property seed %u: pack dropped: outside_slot %lu insert_refused %lu duplicate %lu no_room %lu preprocess_failed %lu abandoned %lu "
                  "evicted_by_pack %lu unscheduled %lu handback %lu already_processed %lu retired %lu does_not_fit %lu",
                  seed, d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7], d[8], d[9], d[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_RETIRED_IDX ],
                  d[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_DOES_NOT_FIT_IDX ] ));
  FD_TEST( d[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_DOES_NOT_FIT_IDX ] );
  ulong const * h = tctx->yucacl_head_blocked;
  FD_TEST( h[ FD_METRICS_ENUM_YUCACL_HEAD_BLOCKED_V_NOTHING_IN_FLIGHT_IDX ]+h[ FD_METRICS_ENUM_YUCACL_HEAD_BLOCKED_V_GRACE_EXPIRED_IDX ]==
           d[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_DOES_NOT_FIT_IDX ] );
  fd_rng_delete( fd_rng_leave( rng ) );
}

/* The reconcile after pack evicted bundles (pack evicts a bundle only
   when its eight samples all are, so the eviction is done here by
   hand): the batches pack no longer holds, the head, one in the middle
   and the tail, are answered CONTAINER_FULL and forgotten, the others
   stay tracked in their order */

static void
test_tile_pack_evicted( void ) {
  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );
  ulong const n = 10UL;
  for( uint seq=0U; seq<n; seq++ ) t_member( seq, 5, 1, 10UL, 0, 1, 1, 10000UL+seq, p_acct[ seq%8U ], 0 );
  FD_TEST( tctx->yucacl_work_cnt==n );
  uint gone[ 3 ] = { 0U, 4U, (uint)n-1U };
  for( ulong i=0UL; i<3UL; i++ ) {
    fd_txn_p_t txnp[1];
    make_txn( txnp, 10000UL+gone[ i ], 10000U, 1.0, p_acct[ gone[ i ]%8U ], "" );
    FD_TEST( fd_pack_delete_yucacl_bundle( tctx->pack, fd_txn_get_signatures( TXN( txnp ), txnp->payload ), gone[ i ], 5 )==1UL );
  }
  pack_tile_yucacl_evict_pending( tctx, PACK_YUCACL_EVICT_PACK_EVICTED );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_EVICTED_BY_PACK_IDX )==3UL );
  FD_TEST( !tctx->yucacl_scheduled_cnt && tctx->yucacl_work_cnt==n-3UL );
  pack_tile_yucacl_drain_results( tctx, tstem, ULONG_MAX );
  for( ulong i=0UL; i<3UL; i++ ) {
    fd_yucacl_result_t const * res = t_result();
    FD_TEST( res && res->seq_id==gone[ i ] && res->scheduling_error==yuca_types_SchedulingError_CONTAINER_FULL );
  }
  FD_TEST( !t_result() );
  uint  expect[] = { 1U, 2U, 3U, 5U, 6U, 7U, 8U };
  ulong cnt      = 0UL;
  for( ulong w = pack_yucacl_work_dlist_iter_fwd_init( tctx->yucacl_pending, tctx->yucacl_work );
       !pack_yucacl_work_dlist_iter_done( w, tctx->yucacl_pending, tctx->yucacl_work );
       w = pack_yucacl_work_dlist_iter_fwd_next( w, tctx->yucacl_pending, tctx->yucacl_work ) ) {
    pack_yucacl_work_t const * work = &tctx->yucacl_work[ w ];
    FD_TEST( cnt<n-3UL && work->seq_id==expect[ cnt++ ] && work->indexed_mask==1 );
    FD_TEST( pack_tile_yucacl_work_find( tctx, work->sig[ 0 ], 0, NULL )==w );
  }
  FD_TEST( cnt==n-3UL );
}

/* No room to track another batch: the batches scheduled and not yet
   reported count, and the next one is answered CONTAINER_FULL, out of
   pack.  Those of a slot that is over are forgotten when the next
   starts. */

static void
test_tile_no_room( void ) {
  tile_new();
  t_own( 1 );
  t_become_leader( 10UL );
  ulong cnt;
  uint  seq = 0U;
  while( tctx->yucacl_scheduled_cnt<tctx->yucacl_work_max-8UL ) {
    t_member( seq, 5, 1, 10UL, 0, 1, 1, 10000UL+seq, p_acct[ seq%8U ], 0 );
    seq++;
    t_credit();
    t_execle_done( 0UL ); t_execle_done( 1UL );
    while( t_microblock( 0UL, &cnt ) || t_microblock( 1UL, &cnt ) );
  }
  for( ulong k=0UL; k<8UL; k++ ) { t_member( seq, 5, 1, 10UL, 0, 1, 1, 10000UL+seq, "A", 0 ); seq++; }
  FD_TEST( tctx->yucacl_work_cnt==tctx->yucacl_work_max );
  ulong avail = fd_pack_avail_txn_cnt( tctx->pack );
  t_member( seq, 5, 1, 10UL, 0, 1, 1, 10000UL+seq, "A", 0 );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_NO_ROOM_IDX )==1UL && fd_pack_avail_txn_cnt( tctx->pack )==avail );
  pack_tile_yucacl_drain_results( tctx, tstem, ULONG_MAX );
  fd_yucacl_result_t const * res = t_result();
  FD_TEST( res && res->seq_id==seq && res->scheduling_error==yuca_types_SchedulingError_CONTAINER_FULL && !t_result() );

  /* The next slot: room again */
  t_become_leader( 11UL );
  FD_TEST( !tctx->yucacl_scheduled_cnt && !tctx->yucacl_work_cnt );
}

/* t_fill_block fills slot 10's block with batches of 1.4M CUs, each on
   its own account, landed, until two more do not fit.  Returns the
   cost of one. */

static ulong
t_block_cost( void ) {
  fd_pack_limits_usage_t usage[1];
  fd_pack_get_block_limits( tctx->pack, usage, NULL );
  return usage->block_cost;
}

static ulong
t_fill_block( void ) {
  static char const fill[] = "abcdefghijklmnopqrstuvwxyz0123456789";
  fd_pack_limits_t lim[1];
  fd_pack_get_block_limits( tctx->pack, NULL, lim );
  t_compute = 1400000U;
  ulong cost = 0UL;
  ulong cnt;
  for( uint i=0U; ; i++ ) {
    FD_TEST( i<sizeof(fill)-1UL );
    ulong before = t_block_cost();
    if( cost && lim->max_cost_per_block-before<2UL*cost ) break;
    char w[ 2 ] = { fill[ i ], '\0' };
    t_member( 800U+i, 5, 1, 10UL, 0, 1, 1, 8000UL+i, w, 0 );
    t_credit();
    FD_TEST( t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
    cost = t_block_cost()-before;
    t_execle_done( 0UL );
    t_credit();
    FD_TEST( tctx->execle_idle_bitset==3UL );
  }
  t_compute = 10000U;
  return cost;
}

/* t_dnf_setup fills slot 10's block, puts X in flight on execle 0,
   then sends A, two members of 1.4M CUs that do not fit, and B, one on
   A's account that would.  Returns the member of A that does not fit.
   Execle 1 then idles: A holds the head, B waits behind it, far past
   upstream's FD_PACK_SKIP_CNT. */

static ulong
t_dnf_setup( int rebates ) {
  tile_new();
  tctx->use_consumed_cus = rebates;
  tctx->in_kind[ 3 ]     = IN_KIND_EXECLE;
  t_own( 1 );
  t_become_leader( 10UL );
  ulong cost = t_fill_block();

  ulong cnt;
  fd_txn_e_t const * mb;
  t_member( 900U, 5, 1, 10UL, 0, 1, 1, 9000UL, "x", 0 );
  t_credit();
  mb = t_microblock( 0UL, &cnt );
  FD_TEST( mb && mb->yucacl.seq_id==900U );
  fd_pack_limits_t lim[1];
  fd_pack_get_block_limits( tctx->pack, NULL, lim );
  ulong left = lim->max_cost_per_block-t_block_cost();
  FD_TEST( left<2UL*cost );

  t_compute = 1400000U;
  t_member( 901U, 5, 1, 10UL, 0, 2, 1, 9010UL, "K", 0 );
  t_member( 901U, 5, 1, 10UL, 1, 2, 1, 9011UL, "K", 0 );
  t_compute = 10000U;
  t_member( 902U, 5, 1, 10UL, 0, 1, 1, 9020UL, "K", 0 );
  /* C shares no account with any and fits: it does not run ahead of a
     head that does not fit */
  t_member( 903U, 5, 1, 10UL, 0, 1, 1, 9030UL, "J", 0 );

  for( ulong k=0UL; k<200UL; k++ ) {
    t_credit();
    FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
    FD_TEST( !t_result() );
  }
  FD_TEST( !t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_DOES_NOT_FIT_IDX ) );
  return left>=cost ? 1UL : 0UL;
}

/* t_dnf_finish runs credits until B is scheduled, and checks A was
   answered (a_answered: with the cost error at member a_fails) before,
   or scheduled whole before */

static void
t_dnf_finish( int   a_answered,
              ulong a_fails ) {
  int a_done = 0;
  int b_ran  = 0;
  int c_ran  = 0;
  ulong cnt;
  fd_txn_e_t const * mb;
  for( ulong k=0UL; k<8UL && !( b_ran && c_ran ); k++ ) {
    t_credit();
    fd_yucacl_result_t const * res;
    while( (res = t_result()) ) {
      FD_TEST( a_answered && res->seq_id==901U && !a_done );
      FD_TEST( res->slot==10UL && res->txn_cnt==2U && !res->execution_success && res->scheduling_error==FD_YUCACL_SCHED_ERR_NONE );
      FD_TEST( res->batch_err==FD_YUCACL_BATCH_ERR_NONE && res->sanitize_success[ 0 ] && res->sanitize_success[ 1 ] );
      FD_TEST( res->transaction_err_cnt==2U );
      FD_TEST( res->transaction_err[ a_fails ]==yuca_types_TransactionErrorReason_WOULD_EXCEED_MAX_BLOCK_COST_LIMIT );
      FD_TEST( res->transaction_err[ 1UL-a_fails ]==yuca_types_TransactionErrorReason_COMMIT_CANCELLED );
      a_done = 1;
    }
    for( ulong i=0UL; i<2UL; i++ ) {
      if( !(mb = t_microblock( i, &cnt )) ) continue;
      if( mb->yucacl.seq_id==901U ) {
        FD_TEST( !a_answered && !a_done && cnt==2UL );
        a_done = 1;
        t_execle_done( i ); /* B waits on its account */
        continue;
      }
      FD_TEST( a_done && cnt==1UL );
      if( mb->yucacl.seq_id==903U ) { c_ran = 1; t_execle_done( i ); continue; }
      FD_TEST( mb->yucacl.seq_id==902U );
      b_ran = 1;
    }
  }
  FD_TEST( a_done && b_ran && c_ran );
  FD_TEST( t_dropped( FD_METRICS_ENUM_YUCACL_PACK_DROP_V_DOES_NOT_FIT_IDX )==(ulong)a_answered );
  FD_TEST( tctx->yucacl_work_cnt==tctx->yucacl_scheduled_cnt );
}

/* t_held checks YucaclHeadBlocked */

static void
t_held( ulong nothing_in_flight,
        ulong grace_expired,
        ulong fit_in_grace ) {
  ulong const * h = tctx->yucacl_head_blocked;
  FD_TEST( h[ FD_METRICS_ENUM_YUCACL_HEAD_BLOCKED_V_NOTHING_IN_FLIGHT_IDX ]==nothing_in_flight );
  FD_TEST( h[ FD_METRICS_ENUM_YUCACL_HEAD_BLOCKED_V_GRACE_EXPIRED_IDX     ]==grace_expired     );
  FD_TEST( h[ FD_METRICS_ENUM_YUCACL_HEAD_BLOCKED_V_FIT_IN_GRACE_IDX      ]==fit_in_grace      );
}

/* t_rebate: an execle's rebate of cus for slot 10 */

static void
t_rebate( ulong cus ) {
  fd_pack_rebate_t rebate = { .total_cost_rebate = cus };
  t_frag( 3UL, 10UL, &rebate, FD_PACK_REBATE_MIN_SZ );
}

/* The order: a batch is never scheduled before every earlier batch it
   conflicts with is answered.  A does not fit the block, B after it, on
   its account, would.  A holds the head while cost in flight could
   make room, then, with nothing in flight, is answered NotCommitted
   with the cost error and leaves; only then does B run. */

static void
test_tile_does_not_fit( void ) {
  /* No CU rebates: X done, A is answered at once.  Held, A's wait is
     DoesNotFit */
  ulong a_fails = t_dnf_setup( 0 );
  FD_TEST( tctx->yucacl_head_state==FD_METRICS_ENUM_YUCACL_BATCH_WAIT_V_DOES_NOT_FIT_IDX );
  t_execle_done( 0UL );
  t_dnf_finish( 1, a_fails );
  t_held( 1UL, 0UL, 0UL );

  /* With rebates, A waits for those X's execle still owes: one that
     makes room comes, A runs, then B */
  t_dnf_setup( 1 );
  t_execle_done( 0UL );
  for( ulong k=0UL; k<16UL; k++ ) {
    ulong cnt;
    t_credit();
    FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) && !t_result() );
  }
  t_rebate( 4000000UL );
  t_dnf_finish( 0, 0UL );
  t_held( 0UL, 0UL, 1UL );

  /* None comes: A is answered once PACK_YUCACL_REBATE_GRACE_NS passed */
  a_fails = t_dnf_setup( 1 );
  t_execle_done( 0UL );
  t_credit();
  FD_TEST( !t_result() && tctx->yucacl_dnf_idle_ns );
  long deadline = tctx->yucacl_dnf_idle_ns+PACK_YUCACL_REBATE_GRACE_NS;
  while( pack_tile_yucacl_now_ns( tctx )<deadline ) {
    ulong cnt;
    t_credit();
    FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
  }
  t_dnf_finish( 1, a_fails );
  t_held( 0UL, 1UL, 0UL );
}

/* The builder's batches stop at [tiles.pack] max_block_size_kib, which
   it does not know: those past it are answered with the cost error, all
   in one rebate grace, and the block stays the builder's.  The next
   slot takes batches again. */

static void
test_tile_block_size( void ) {
  tile_new();
  t_answered_track           = 0;
  tctx->use_consumed_cus     = 1;
  tctx->max_shreds_per_block = FD_SHRED_BATCH_PACK_MIN_SHREDS;
  t_own( 1 );
  ulong const refused = 64UL;
  uint        seq     = 0U;
  for( ulong slot=10UL; slot<12UL; slot++ ) {
    t_become_leader( slot );
    FD_TEST( tctx->slot_max_data<(1UL<<16) );
    ulong cnt;
    for(;;) {
      t_member( seq, 5, 1, slot, 0, 1, 1, 20000UL+seq, "A", 0 );
      t_credit();
      if( !t_microblock( 0UL, &cnt ) ) break;
      t_execle_done( 0UL );
      t_credit(); /* execle 0 idle again */
      t_executed( 20000UL+seq, 1 );
      seq++;
    }
    uint first = seq++;
    for( ulong i=1UL; i<refused; i++ ) { t_member( seq, 5, 1, slot, 0, 1, 1, 20000UL+seq, "A", 0 ); seq++; }

    ulong answered = 0UL;
    ulong credits  = 0UL; /* since the first answer */
    long  deadline = fd_log_wallclock()+(long)10e9;
    while( answered<refused ) {
      FD_TEST( fd_log_wallclock()<deadline );
      t_credit();
      FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
      fd_yucacl_result_t const * res;
      while( (res = t_result()) ) {
        FD_TEST( res->seq_id==first+(uint)answered && res->slot==slot );
        FD_TEST( res->transaction_err[ 0 ]==yuca_types_TransactionErrorReason_WOULD_EXCEED_MAX_BLOCK_COST_LIMIT );
        answered++;
      }
      credits += !!answered;
    }
    FD_TEST( credits<=2UL*refused );
    FD_TEST( tctx->yucacl_head_blocked[ FD_METRICS_ENUM_YUCACL_HEAD_BLOCKED_V_GRACE_EXPIRED_IDX ]==(slot-9UL)*refused );

    fd_pack_limits_usage_t usage[1];
    fd_pack_get_block_limits( tctx->pack, usage, NULL );
    FD_TEST( usage->block_data_bytes<=tctx->slot_max_data && usage->block_data_bytes+FD_TPU_MTU>tctx->slot_max_data );
    FD_TEST( tctx->yucacl_override && tctx->leader_slot==slot );
    tctx->slot_end_ns = 0L;
    for( ulong k=0UL; k<2UL; k++ ) t_credit(); /* the slot ends, the execles drain */
    FD_TEST( tctx->leader_slot==ULONG_MAX && !tctx->drain_execle );
  }
}

/* t_slot_end_answers: n batches for slot 10 wait on execle 0's
   account; slot 11 opens, their OUTSIDE answers queued, execle 0 done,
   and a batch for slot 11 sent */

static void
t_slot_end_answers( ulong n ) {
  tile_new();
  t_answered_track = 0;
  t_own( 1 );
  t_become_leader( 10UL );
  ulong cnt;
  t_member( 0U, 5, 1, 10UL, 0, 1, 1, 7000UL, "Q", 0 ); /* in flight on execle 0, never done in slot 10 */
  t_credit();
  FD_TEST( t_microblock( 0UL, &cnt ) );
  for( uint seq=1U; seq<=n; seq++ ) t_member( seq, 5, 1, 10UL, 0, 1, 1, 7000UL+seq, "Q", 0 );
  FD_TEST( tctx->yucacl_work_cnt==n+1UL );
  while( t_result() );
  t_become_leader( 11UL );
  t_execle_done( 0UL );
  t_member( 500U, 5, 1, 11UL, 0, 1, 1, 7500UL, "R", 0 );
  FD_TEST( tctx->yucacl_result_cnt==n );
}

/* t_slot_end_finish runs credits, reading what pack publishes, until the
   batch for slot 11 runs: every answer published before it.  Returns
   the credits it took. */

static ulong
t_slot_end_finish( ulong n,
                   ulong answered ) {
  ulong cnt;
  for( ulong credits=0UL; credits<2UL*n; credits++ ) {
    t_credit();
    fd_yucacl_result_t const * res;
    while( (res = t_result()) ) {
      FD_TEST( res->slot==10UL && res->scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
      answered++;
    }
    fd_txn_e_t const * mb = t_microblock( 0UL, &cnt );
    if( !mb ) mb = t_microblock( 1UL, &cnt );
    if( !mb ) continue;
    FD_TEST( mb->yucacl.seq_id==500U && answered==n );
    return credits;
  }
  FD_LOG_ERR(( "the batch for slot 11 never ran" ));
}

/* A slot ends with many batches pending: their OUTSIDE answers no
   longer hold the next slot's first batch one credit per answer, all
   published before it runs, and never past pack's credit on
   pack_yucacl */

static void
test_tile_slot_end_answers( void ) {
  ulong const n = 100UL;

  /* The yucacl tile keeps up: all in the first credit, which ends the
     execles' drain, and the batch runs in the next */
  t_slot_end_answers( n );
  FD_TEST( t_slot_end_finish( n, 0UL )==1UL );

  /* It is behind: only what its credit allows, and the batch waits */
  t_slot_end_answers( n );
  ulong left = 10UL;
  t_yucacl_cons = t_seqs[ T_OUT_YUCACL ]-( T_LINK_DEPTH-PACK_YUCACL_RESULT_CREDIT_RESERVE-left );
  ulong seq0 = t_seqs[ T_OUT_YUCACL ];
  ulong cnt;
  t_credit();
  FD_TEST( t_seqs[ T_OUT_YUCACL ]-seq0==left && tctx->yucacl_result_cnt==n-left );
  FD_TEST( !t_microblock( 0UL, &cnt ) && !t_microblock( 1UL, &cnt ) );
  t_credit();
  FD_TEST( t_seqs[ T_OUT_YUCACL ]==seq0+left );
  tl[ T_OUT_YUCACL ].rx = seq0; /* it read up to there */
  t_yucacl_cons         = seq0;
  t_slot_end_finish( n, 0UL );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) );
  FD_TEST( fd_rng_join( fd_rng_new( _rng, 0U, 0UL ) ) );

  test_leader_state();

  test_fifo();
  test_atomic();
  test_head_blocks();
  test_votes_are_transactions();
  test_ready();
  test_defer_budget();
  test_lookup();
  test_ordinal_rebase();
  test_overtake();
  test_keep();
  test_pre_rotation();
  test_keep_cap();
  test_keep_rebase();

  test_tile_local_traffic();
  test_tile_local_phase();
  test_tile_client_mode();
  test_tile_reclaim();
  test_tile_no_reclaim();
  test_tile_reclaim_later_only();
  test_tile_local_pool_full();
  test_tile_handback();
  test_tile_results();
  test_tile_crank_builder();
  test_tile_timing();
  test_tile_overtake();
  test_tile_wait_split();
  test_tile_slot_counts();
  test_tile_held_outside();
  test_tile_window_timing();
  test_tile_crank_client();
  test_tile_slot_end_keeps_later();
  test_tile_slot_end_far_ahead();
  test_tile_crank_blocked_head();
  test_tile_no_bundle_tile();
  test_tile_pack_evicted();
  test_tile_no_room();
  test_tile_be_keep();
  test_tile_pool_full();
  test_tile_does_not_fit();
  test_tile_block_size();
  test_tile_slot_end_answers();

  ulong step_cnt = fd_env_strip_cmdline_ulong( &argc, &argv, "--steps", NULL, 20000UL );
  uint  seed0    = fd_env_strip_cmdline_uint ( &argc, &argv, "--seed",  NULL, 1U     );
  ulong seed_cnt = fd_env_strip_cmdline_ulong( &argc, &argv, "--seeds", NULL, 4UL    );
  for( ulong s=0UL; s<seed_cnt; s++ ) test_tile_property( seed0+(uint)s, step_cnt );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
