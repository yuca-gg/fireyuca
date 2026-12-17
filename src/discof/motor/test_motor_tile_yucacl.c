/* test_motor_tile_yucacl: the yucacl hooks of the motor tile
   (fd_motor_tile_yucacl.h), on its own unprivileged_init and
   returnable_frag, and on its stem run loop.  Without the yucacl tile
   motor is stock, its stem burst included.  With it, a committed
   batch's result goes out on poh_yucacl once its entry went to shred,
   each Yuca transaction is reported on executed_txn, landed or not, the
   validator's own never, a microblock motor holds publishes nothing
   until it is taken, and one of a slot that is over is answered as not
   committed.  A full executed_txn holds motor back without losing a
   frag. */

struct fd_motor_tile;
static int test_should_shutdown( struct fd_motor_tile * ctx );
#define STEM_CALLBACK_SHOULD_SHUTDOWN test_should_shutdown

#include "fd_motor_tile.c"

#include <stdlib.h> /* aligned_alloc */

int volatile const fd_startup_skip_checks = 1; /* fd_startup.c */

#define DEPTH       (16UL)
#define IN_EXECLE   (0UL)
#define IN_PACK     (1UL)
#define IN_REPLAY   (2UL)
#define OUT_SHRED   (0UL)
#define OUT_REPLAY  (1UL)
#define OUT_EXEC    (2UL)
#define OUT_YUCACL  (3UL)
#define OUT_CNT     (4UL)
#define LEADER_SLOT (10UL)

static fd_wksp_t *       wksp;
static fd_topo_t         topo[1];
static fd_motor_tile_t * ctx;
static fd_frag_meta_t *  mcaches     [ OUT_CNT ];
static ulong             seqs        [ OUT_CNT ];
static ulong             depths      [ OUT_CNT ];
static ulong             cr_avail    [ OUT_CNT ];
static int               out_reliable[ OUT_CNT ];
static ulong             min_cr_avail;
static fd_stem_context_t stem[1];

static void *
test_dcache_new( ulong mtu ) {
  ulong  data_sz = fd_dcache_req_data_sz( mtu, DEPTH, 1UL, 1 );
  void * mem     = fd_wksp_alloc_laddr( wksp, fd_dcache_align(), fd_dcache_footprint( data_sz, 0UL ), 1UL );
  FD_TEST( mem );
  void * dcache = fd_dcache_join( fd_dcache_new( mem, data_sz, 0UL ) );
  FD_TEST( dcache );
  return dcache;
}

static fd_frag_meta_t *
test_mcache_new( void ) {
  void * mem = fd_wksp_alloc_laddr( wksp, fd_mcache_align(), fd_mcache_footprint( DEPTH, 0UL ), 1UL );
  FD_TEST( mem );
  fd_frag_meta_t * mcache = fd_mcache_join( fd_mcache_new( mem, DEPTH, 0UL, 0UL ) );
  FD_TEST( mcache );
  return mcache;
}

/* test_motor_new: a motor tile from its own unprivileged_init, on a
   topology with its three ins and two outs, and with the yucacl tile's
   executed_txn and poh_yucacl outs if yucacl.  The stem context has an
   mcache per out, unreliable. */

static void
test_motor_new( int yucacl ) {
  ulong tag = 1UL;
  fd_wksp_tag_free( wksp, &tag, 1UL );
  memset( topo, 0, sizeof(fd_topo_t) );
  FD_TEST( fd_pod_new( topo->props, sizeof(topo->props) ) );
  topo->workspaces[ 0 ].wksp = wksp;
  fd_topo_tile_t * tile = topo->tiles;

  void * scratch = fd_wksp_alloc_laddr( wksp, scratch_align(), scratch_footprint( tile ), 1UL );
  FD_TEST( scratch );
  fd_memset( scratch, 0xA5, scratch_footprint( tile ) );
  topo->objs[ 0 ].offset = fd_wksp_gaddr( wksp, scratch );

  char const * names[ 7 ] = { "execle_poh", "pack_poh", "replay_slot", "poh_shred", "poh_replay", "executed_txn", "poh_yucacl" };
  ulong const  mtus [ 7 ] = { FD_EXECLE_POH_MTU, sizeof(fd_done_packing_t), sizeof(fd_replay_message_t), FD_POH_SHRED_MTU,
                              sizeof(fd_poh_leader_slot_ended_t), FD_TXN_SIGNATURE_SZ, sizeof(fd_yucacl_result_t) };
  for( ulong i=0UL; i<7UL; i++ ) {
    fd_topo_link_t * link = topo->links+i;
    fd_cstr_ncpy( link->name, names[ i ], sizeof(link->name) );
    link->mtu             = mtus[ i ];
    link->dcache_obj_id   = i+1UL;
    link->dcache          = test_dcache_new( mtus[ i ] );
    topo->objs[ i+1UL ].id = i+1UL;
    if( i<3UL ) tile->in_link_id [ i     ] = i;
    else        tile->out_link_id[ i-3UL ] = i;
  }
  topo->link_cnt = 7UL;
  tile->in_cnt   = 3UL;
  tile->out_cnt  = yucacl ? 4UL : 2UL;
  unprivileged_init( topo, tile );
  ctx = scratch;
  FD_TEST( ctx->slot==ULONG_MAX && !ctx->expect_pack_idx );
  FD_TEST( ctx->in_kind[ IN_EXECLE ]==IN_KIND_EXECLE && ctx->in_kind[ IN_PACK ]==IN_KIND_PACK && ctx->in_kind[ IN_REPLAY ]==IN_KIND_REPLAY );
  FD_TEST( ctx->shred_out->idx==OUT_SHRED && ctx->replay_out->idx==OUT_REPLAY );
  FD_TEST( ctx->yucacl->executed_txn_out->idx==( yucacl ? OUT_EXEC   : ULONG_MAX ) );
  FD_TEST( ctx->yucacl->result_out->idx      ==( yucacl ? OUT_YUCACL : ULONG_MAX ) );
  FD_TEST( !ctx->yucacl->result_published && !ctx->yucacl->stale_answered );

  for( ulong i=0UL; i<OUT_CNT; i++ ) {
    mcaches     [ i ] = test_mcache_new();
    seqs        [ i ] = 0UL;
    depths      [ i ] = DEPTH;
    cr_avail    [ i ] = DEPTH;
    out_reliable[ i ] = 0;
  }
  min_cr_avail = DEPTH;
  *stem = (fd_stem_context_t){
    .mcaches             = mcaches,
    .seqs                = seqs,
    .depths              = depths,
    .cr_avail            = cr_avail,
    .min_cr_avail        = &min_cr_avail,
    .cr_decrement_amount = 1UL,
    .out_reliable        = out_reliable,
  };
}

/* test_leader delivers replay's reset to slot-1 and its became_leader
   of slot: motor publishes the block header */

static void
test_leader( ulong slot ) {
  ulong  chunk = ctx->in[ IN_REPLAY ].chunk0;
  void * frag  = fd_chunk_to_laddr( wksp, chunk );
  fd_poh_reset_t * reset = frag;
  fd_memset( reset, 0, sizeof(fd_poh_reset_t) );
  reset->completed_slot = slot-1UL;
  FD_TEST( !returnable_frag( ctx, IN_REPLAY, 0UL, REPLAY_SIG_RESET, chunk, sizeof(fd_poh_reset_t), 0UL, 0UL, 0UL, stem ) );
  fd_became_leader_t * leader = frag;
  fd_memset( leader, 0, sizeof(fd_became_leader_t) );
  leader->slot = slot;
  FD_TEST( !returnable_frag( ctx, IN_REPLAY, 0UL, REPLAY_SIG_BECAME_LEADER, chunk, sizeof(fd_became_leader_t), 0UL, 0UL, 0UL, stem ) );
  FD_TEST( ctx->slot==slot );
}

/* test_txn: a transaction of a microblock, its signature all id */

static void
test_txn( fd_txn_p_t * txn,
          uchar        id,
          int          yuca,
          int          landed ) {
  fd_memset( txn, 0, sizeof(fd_txn_p_t) );
  txn->payload_sz = FD_TXN_SIGNATURE_SZ;
  txn->source_tpu = yuca ? FD_TXN_M_TPU_SOURCE_YUCA : FD_TXN_M_TPU_SOURCE_QUIC;
  txn->flags      = landed ? FD_TXN_P_FLAGS_SANITIZE_SUCCESS|FD_TXN_P_FLAGS_EXECUTE_SUCCESS : 0U;
  TXN( txn )->signature_cnt = 1U;
  TXN( txn )->signature_off = 0U;
  fd_memset( txn->payload, id, FD_TXN_SIGNATURE_SZ );
}

/* test_microblock writes the microblock execle publishes for txns at
   chunk of the execle in, res after its trailer if not NULL, and
   returns its size */

static ulong
test_microblock( ulong                      chunk,
                 fd_txn_p_t const *         txns,
                 ulong                      txn_cnt,
                 fd_yucacl_result_t const * res ) {
  uchar * dst = fd_chunk_to_laddr( wksp, chunk );
  fd_memcpy( dst, txns, txn_cnt*sizeof(fd_txn_p_t) );
  fd_microblock_trailer_t * trailer = (fd_microblock_trailer_t *)( dst+txn_cnt*sizeof(fd_txn_p_t) );
  fd_memset( trailer, 0, sizeof(fd_microblock_trailer_t) );
  trailer->hash[ 0 ] = (uchar)txn_cnt;
  trailer->hash[ 1 ] = txns[ 0 ].payload[ 0 ];
  if( !res ) return txn_cnt*sizeof(fd_txn_p_t) + sizeof(fd_microblock_trailer_t);
  FD_TEST( txn_cnt==1UL );
  return fd_yucacl_microblock_attach_result( trailer, res );
}

/* test_frag hands motor the microblock of slot, pack_idx, from execle */

static int
test_frag( ulong slot,
           uint  pack_idx,
           ulong sz ) {
  return returnable_frag( ctx, IN_EXECLE, 0UL, fd_disco_execle_sig( slot, pack_idx ), ctx->in[ IN_EXECLE ].chunk0, sz, 0UL, 0UL, 0UL, stem );
}

static void
test_done( ulong slot,
           uint  pack_idx ) {
  ulong chunk = ctx->in[ IN_PACK ].chunk0;
  fd_done_packing_t * done = fd_chunk_to_laddr( wksp, chunk );
  fd_memset( done, 0, sizeof(fd_done_packing_t) );
  done->end_slot_reason = FD_PACK_END_SLOT_REASON_TIME;
  FD_TEST( !returnable_frag( ctx, IN_PACK, 0UL, fd_disco_execle_sig( slot, pack_idx ), chunk, sizeof(fd_done_packing_t), 0UL, 0UL, 0UL, stem ) );
}

static void
test_footer( ulong slot ) {
  ulong chunk = ctx->in[ IN_REPLAY ].chunk0;
  fd_replay_leader_footer_t * footer = fd_chunk_to_laddr( wksp, chunk );
  fd_memset( footer, 0, sizeof(fd_replay_leader_footer_t) );
  footer->slot = slot;
  FD_TEST( !returnable_frag( ctx, IN_REPLAY, 0UL, REPLAY_SIG_LEADER_FOOTER, chunk, sizeof(fd_replay_leader_footer_t), 0UL, 0UL, 0UL, stem ) );
}

/* test_exec checks frag seq of executed_txn: sig kind, signature id */

static void
test_exec( ulong seq,
           ulong kind,
           uchar id ) {
  fd_frag_meta_t const * meta = mcaches[ OUT_EXEC ] + fd_mcache_line_idx( seq, DEPTH );
  FD_TEST( fd_frag_meta_seq_query( meta )==seq );
  FD_TEST( meta->sig==kind && meta->sz==FD_TXN_SIGNATURE_SZ );
  uchar const * sig = fd_chunk_to_laddr_const( wksp, meta->chunk );
  for( ulong i=0UL; i<FD_TXN_SIGNATURE_SZ; i++ ) FD_TEST( sig[ i ]==id );
}

static fd_yucacl_result_t const *
test_result( ulong seq ) {
  fd_frag_meta_t const * meta = mcaches[ OUT_YUCACL ] + fd_mcache_line_idx( seq, DEPTH );
  FD_TEST( fd_frag_meta_seq_query( meta )==seq && meta->sz==sizeof(fd_yucacl_result_t) );
  return fd_chunk_to_laddr_const( wksp, meta->chunk );
}

static fd_yucacl_result_t
test_committed_res( uint seq_id ) {
  fd_yucacl_result_t res = fd_yucacl_result_base( seq_id, 3, LEADER_SLOT, 1 );
  res.execution_success = 1U;
  fd_yucacl_result_mark_sanitize_success_all( &res );
  res.consumed_cus[ 0 ] = 150U;
  return res;
}

/* test_block runs one leader slot through motor: the header, the
   microblocks below, the slot's end, the footer and the alpentick.
   With yucacl the committed microblocks carry their batch's result, as
   execle attaches it; without, they carry none, as execle without the
   yucacl tile.  Copies what motor gave shred, frag after frag, into
   shred_out (at most DEPTH frags) and returns how many. */

static uchar shred_frags[ 2 ][ DEPTH ][ FD_POH_SHRED_MTU ];
static ulong shred_sz   [ 2 ][ DEPTH ];

static ulong
test_block( int yucacl ) {
  test_motor_new( yucacl );
  test_leader( LEADER_SLOT );

  fd_txn_p_t         txns[ MAX_TXN_PER_MICROBLOCK ];
  fd_yucacl_result_t res;
  ulong              chunk = ctx->in[ IN_EXECLE ].chunk0;
  uint               pack_idx = 0U;

  /* A committed batch's microblock */
  test_txn( &txns[ 0 ], 7, 1, 1 );
  res = test_committed_res( 41U );
  FD_TEST( !test_frag( LEADER_SLOT, pack_idx++, test_microblock( chunk, txns, 1UL, yucacl ? &res : NULL ) ) );
  /* Landed and not, Yuca and the validator's own */
  test_txn( &txns[ 0 ], 8,  0, 1 );
  test_txn( &txns[ 1 ], 9,  1, 0 );
  test_txn( &txns[ 2 ], 10, 0, 0 );
  test_txn( &txns[ 3 ], 11, 1, 1 );
  FD_TEST( !test_frag( LEADER_SLOT, pack_idx++, test_microblock( chunk, txns, 4UL, NULL ) ) );
  /* Nothing executed: no entry */
  for( ulong i=0UL; i<3UL; i++ ) test_txn( &txns[ i ], (uchar)( 20UL+i ), 1, 0 );
  FD_TEST( !test_frag( LEADER_SLOT, pack_idx++, test_microblock( chunk, txns, 3UL, NULL ) ) );
  /* A full microblock of the validator's own, all landed */
  for( ulong i=0UL; i<MAX_TXN_PER_MICROBLOCK; i++ ) test_txn( &txns[ i ], (uchar)( 50UL+i ), 0, 1 );
  FD_TEST( !test_frag( LEADER_SLOT, pack_idx++, test_microblock( chunk, txns, MAX_TXN_PER_MICROBLOCK, NULL ) ) );
  /* Another committed batch, the last microblock of the slot */
  test_txn( &txns[ 0 ], 12, 1, 1 );
  res = test_committed_res( 42U );
  FD_TEST( !test_frag( LEADER_SLOT, pack_idx++, test_microblock( chunk, txns, 1UL, yucacl ? &res : NULL ) ) );

  test_done( LEADER_SLOT, pack_idx++ );
  FD_TEST( seqs[ OUT_REPLAY ]==1UL );
  test_footer( LEADER_SLOT );

  ulong cnt = seqs[ OUT_SHRED ];
  FD_TEST( cnt<=DEPTH );
  for( ulong seq=0UL; seq<cnt; seq++ ) {
    fd_frag_meta_t const * meta = mcaches[ OUT_SHRED ] + fd_mcache_line_idx( seq, DEPTH );
    FD_TEST( fd_frag_meta_seq_query( meta )==seq );
    shred_sz[ yucacl ][ seq ] = meta->sz;
    fd_memcpy( shred_frags[ yucacl ][ seq ], fd_chunk_to_laddr_const( wksp, meta->chunk ), meta->sz );
  }
  return cnt;
}

static void
test_burst( void ) {
  /* Stock without the yucacl tile: the footer and the alpentick.  With
     it, also one executed_txn per transaction of a microblock */
  test_motor_new( 0 );
  FD_TEST( fd_motor_yucacl_burst( ctx->yucacl )==2UL );
  test_motor_new( 1 );
  FD_TEST( fd_motor_yucacl_burst( ctx->yucacl )==MAX_TXN_PER_MICROBLOCK );
}

static void
test_block_unchanged( void ) {
  /* Stock: header, the three entries, footer, alpentick, nothing else */
  ulong stock = test_block( 0 );
  FD_TEST( stock==7UL );
  FD_TEST( seqs[ OUT_REPLAY ]==1UL );
  fd_entry_batch_meta_t const * last = (fd_entry_batch_meta_t const *)shred_frags[ 0 ][ stock-1UL ];
  FD_TEST( last->block_complete==1 );

  /* With the yucacl tile and the results riding the microblocks: the
     same frags to shred, byte for byte, the footer and the alpentick
     included; the results and the reports besides */
  FD_TEST( test_block( 1 )==stock );
  for( ulong seq=0UL; seq<stock; seq++ ) {
    FD_TEST( shred_sz[ 0 ][ seq ]==shred_sz[ 1 ][ seq ] );
    FD_TEST( fd_memeq( shred_frags[ 0 ][ seq ], shred_frags[ 1 ][ seq ], shred_sz[ 0 ][ seq ] ) );
  }
  FD_TEST( seqs[ OUT_REPLAY ]==1UL && seqs[ OUT_YUCACL ]==2UL && seqs[ OUT_EXEC ]==7UL );
  FD_TEST( ctx->yucacl->result_published==2UL && !ctx->yucacl->stale_answered );
  FD_TEST( test_result( 0UL )->seq_id==41U && test_result( 1UL )->seq_id==42U );
  test_exec( 0UL, FD_YUCACL_EXECUTED_TXN_LANDED,   7  );
  test_exec( 1UL, FD_YUCACL_EXECUTED_TXN_UNLANDED, 9  );
  test_exec( 2UL, FD_YUCACL_EXECUTED_TXN_LANDED,   11 );
  for( ulong i=0UL; i<3UL; i++ ) test_exec( 3UL+i, FD_YUCACL_EXECUTED_TXN_UNLANDED, (uchar)( 20UL+i ) );
  test_exec( 6UL, FD_YUCACL_EXECUTED_TXN_LANDED,   12 );
}

static void
test_committed( void ) {
  test_motor_new( 1 );
  test_leader( LEADER_SLOT );
  FD_TEST( seqs[ OUT_SHRED ]==1UL ); /* the header */

  /* A committed batch: its entry to shred, without the result, then the
     result on poh_yucacl, once, and its transaction landed */
  fd_txn_p_t txns[ MAX_TXN_PER_MICROBLOCK ];
  ulong      chunk = ctx->in[ IN_EXECLE ].chunk0;
  test_txn( &txns[ 0 ], 7, 1, 1 );
  fd_yucacl_result_t res = test_committed_res( 41U );
  FD_TEST( !test_frag( LEADER_SLOT, 0U, test_microblock( chunk, txns, 1UL, &res ) ) );
  FD_TEST( seqs[ OUT_SHRED ]==2UL && seqs[ OUT_YUCACL ]==1UL && seqs[ OUT_EXEC ]==1UL );
  FD_TEST( fd_memeq( test_result( 0UL ), &res, sizeof(fd_yucacl_result_t) ) );
  test_exec( 0UL, FD_YUCACL_EXECUTED_TXN_LANDED, 7 );
  fd_frag_meta_t const * meta = mcaches[ OUT_SHRED ] + 1UL;
  FD_TEST( (int)( mcaches[ OUT_YUCACL ]->tspub - meta->tspub )>=0 ); /* the result after the entry */
  FD_TEST( meta->sz==sizeof(fd_entry_batch_meta_t)+sizeof(fd_entry_batch_header_t)+FD_TXN_SIGNATURE_SZ );
  fd_entry_batch_header_t const * hdr = (fd_entry_batch_header_t const *)( (uchar const *)fd_chunk_to_laddr_const( wksp, meta->chunk )+sizeof(fd_entry_batch_meta_t) );
  FD_TEST( hdr->txn_cnt==1UL && hdr->hashcnt_delta==1UL );
  FD_TEST( ctx->yucacl->result_published==1UL );

  /* A result whose microblock has nothing executed (execle attaches
     none such): no entry, so not committed, POH_TIMEOUT */
  test_txn( &txns[ 0 ], 13, 1, 0 );
  res = test_committed_res( 43U );
  res.ord      = 77U;
  res.queue_us     = 1234;
  res.not_ready_us = 56;
  res.head_us      = 78;
  FD_TEST( !test_frag( LEADER_SLOT, 1U, test_microblock( chunk, txns, 1UL, &res ) ) );
  FD_TEST( seqs[ OUT_SHRED ]==2UL && seqs[ OUT_YUCACL ]==2UL && seqs[ OUT_EXEC ]==2UL );
  fd_yucacl_result_t const * out = test_result( 1UL );
  FD_TEST( out->seq_id==43U && out->scheduler_gen==3 && out->slot==LEADER_SLOT && out->txn_cnt==1U );
  FD_TEST( !out->execution_success && out->scheduling_error==yuca_types_SchedulingError_POH_TIMEOUT );
  /* its answer number and queue time kept, the number in the sig, not a COMMITTED */
  FD_TEST( out->ord==77U && out->queue_us==1234 && mcaches[ OUT_YUCACL ][ 1 ].sig==FD_YUCACL_RESULT_SIG( 3, 77U, 0 ) );
  FD_TEST( out->not_ready_us==56 && out->head_us==78 );
  FD_TEST( mcaches[ OUT_YUCACL ][ 0 ].sig==FD_YUCACL_RESULT_SIG( 3, 0U, 1 ) );
  test_exec( 1UL, FD_YUCACL_EXECUTED_TXN_UNLANDED, 13 );
  FD_TEST( ctx->yucacl->result_published==1UL && ctx->yucacl->stale_answered==1UL );

  /* A full microblock of Yuca transactions: as many executed_txn */
  for( ulong i=0UL; i<MAX_TXN_PER_MICROBLOCK; i++ ) test_txn( &txns[ i ], (uchar)( 30UL+i ), 1, 1 );
  FD_TEST( !test_frag( LEADER_SLOT, 2U, test_microblock( chunk, txns, MAX_TXN_PER_MICROBLOCK, NULL ) ) );
  FD_TEST( seqs[ OUT_SHRED ]==3UL && seqs[ OUT_YUCACL ]==2UL && seqs[ OUT_EXEC ]==2UL+MAX_TXN_PER_MICROBLOCK );
  for( ulong i=0UL; i<MAX_TXN_PER_MICROBLOCK; i++ ) test_exec( 2UL+i, FD_YUCACL_EXECUTED_TXN_LANDED, (uchar)( 30UL+i ) );
}

static void
test_held( void ) {
  /* A committed batch's microblock of a slot motor has no leader notice
     for yet: held in its link, nothing published, then taken once the
     notice comes */
  test_motor_new( 1 );
  ulong sig = fd_disco_execle_sig( LEADER_SLOT, 0U );
  FD_TEST( before_frag( ctx, IN_EXECLE, 0UL, sig )==-1 );
  test_leader( LEADER_SLOT-1UL );
  FD_TEST( before_frag( ctx, IN_EXECLE, 0UL, sig )==-1 );
  test_done( LEADER_SLOT-1UL, 0U );
  FD_TEST( !seqs[ OUT_YUCACL ] && !seqs[ OUT_EXEC ] );

  test_leader( LEADER_SLOT );
  sig = fd_disco_execle_sig( LEADER_SLOT, 1U );
  FD_TEST( !before_frag( ctx, IN_EXECLE, 0UL, sig ) );
  fd_txn_p_t txn[1];
  test_txn( txn, 7, 1, 1 );
  fd_yucacl_result_t res = test_committed_res( 41U );
  FD_TEST( !test_frag( LEADER_SLOT, 1U, test_microblock( ctx->in[ IN_EXECLE ].chunk0, txn, 1UL, &res ) ) );
  FD_TEST( seqs[ OUT_YUCACL ]==1UL && seqs[ OUT_EXEC ]==1UL && ctx->yucacl->result_published==1UL );
  test_exec( 0UL, FD_YUCACL_EXECUTED_TXN_LANDED, 7 );
}

static void
test_stale( void ) {
  /* Microblocks of a slot motor no longer leads (motor moved to the
     next slot before taking them, which pack's ordering rules out):
     no entry, the Yuca transactions unlanded though they executed, the
     batch answered POH_TIMEOUT and counted, never dropped */
  test_motor_new( 1 );
  test_leader( LEADER_SLOT );
  test_leader( LEADER_SLOT+1UL );
  ulong shred0 = seqs[ OUT_SHRED ];

  fd_txn_p_t txns[ MAX_TXN_PER_MICROBLOCK ];
  ulong      chunk = ctx->in[ IN_EXECLE ].chunk0;
  test_txn( &txns[ 0 ], 7, 1, 1 );
  fd_yucacl_result_t res = test_committed_res( 41U );
  FD_TEST( !test_frag( LEADER_SLOT, 0U, test_microblock( chunk, txns, 1UL, &res ) ) );
  FD_TEST( seqs[ OUT_SHRED ]==shred0 && seqs[ OUT_YUCACL ]==1UL && seqs[ OUT_EXEC ]==1UL && ctx->expect_pack_idx==1U );
  fd_yucacl_result_t const * out = test_result( 0UL );
  FD_TEST( out->seq_id==41U && out->scheduler_gen==3 && out->slot==LEADER_SLOT && out->txn_cnt==1U );
  FD_TEST( !out->execution_success && out->scheduling_error==yuca_types_SchedulingError_POH_TIMEOUT );
  FD_TEST( !out->transaction_err_cnt && !out->consumed_cus[ 0 ] );
  test_exec( 0UL, FD_YUCACL_EXECUTED_TXN_UNLANDED, 7 );
  FD_TEST( ctx->yucacl->stale_answered==1UL && !ctx->yucacl->result_published );

  /* Without a result: each Yuca transaction unlanded, nothing else */
  test_txn( &txns[ 0 ], 8, 1, 1 );
  test_txn( &txns[ 1 ], 9, 0, 1 );
  test_txn( &txns[ 2 ], 10, 1, 0 );
  FD_TEST( !test_frag( LEADER_SLOT, 1U, test_microblock( chunk, txns, 3UL, NULL ) ) );
  FD_TEST( seqs[ OUT_SHRED ]==shred0 && seqs[ OUT_YUCACL ]==1UL && seqs[ OUT_EXEC ]==3UL && ctx->expect_pack_idx==2U );
  test_exec( 1UL, FD_YUCACL_EXECUTED_TXN_UNLANDED, 8  );
  test_exec( 2UL, FD_YUCACL_EXECUTED_TXN_UNLANDED, 10 );
  FD_TEST( ctx->yucacl->stale_answered==1UL );

  /* Stock: dropped, as upstream */
  test_motor_new( 0 );
  test_leader( LEADER_SLOT );
  test_leader( LEADER_SLOT+1UL );
  shred0 = seqs[ OUT_SHRED ];
  test_txn( &txns[ 0 ], 7, 1, 1 );
  FD_TEST( !test_frag( LEADER_SLOT, 0U, test_microblock( chunk, txns, 1UL, NULL ) ) );
  FD_TEST( seqs[ OUT_SHRED ]==shred0 && ctx->expect_pack_idx==1U );
}

/* The deadlock check: pack -> execle -> motor -> executed_txn -> pack
   is a cycle of reliable links.  Motor's stem run loop, with pack not
   reading executed_txn, takes microblocks only while executed_txn has
   credits for a whole one (STEM_BURST), then holds them in the execle
   link: none taken, no executed_txn frag overrun.  Once pack reads,
   motor takes the rest and every report arrives once, in order.  One
   run of the loop: should_shutdown plays pack. */

#define STEM_IN_DEPTH (64UL)
#define STEM_MB_CNT   (12UL)
#define STEM_HELD     (3UL+2UL*MAX_TXN_PER_MICROBLOCK) /* the reports before motor holds */

static ulong * test_in_fseq;
static ulong * test_pack_fseq;
static ulong   test_pack_seq; /* executed_txn frags pack read */
static int     test_pack_reads;
static long    test_deadline;
static uchar   test_report_id[ STEM_MB_CNT*MAX_TXN_PER_MICROBLOCK ];
static ulong   test_report_cnt;

static int
test_should_shutdown( struct fd_motor_tile * motor ) {
  if( !test_pack_reads ) {
    if( !test_deadline ) test_deadline = fd_log_wallclock()+(long)100e6; /* from the loop's first iteration */
    if( fd_log_wallclock()<test_deadline ) return 0;
    /* 100 ms without pack reading: motor took 3+5+5 reports' worth, 3
       credits are left, fewer than a microblock may take, and it holds
       the rest */
    FD_TEST( motor->expect_pack_idx==3U );
    for( ulong seq=0UL; seq<STEM_HELD; seq++ ) test_exec( seq, FD_YUCACL_EXECUTED_TXN_LANDED, test_report_id[ seq ] );
    FD_TEST( fd_frag_meta_seq_query( mcaches[ OUT_EXEC ]+fd_mcache_line_idx( STEM_HELD, DEPTH ) )!=STEM_HELD );
    FD_TEST( fd_fseq_query( test_in_fseq )<=3UL );
    test_pack_reads = 1;
    test_deadline   = fd_log_wallclock()+(long)10e9;
  }
  for(;;) {
    fd_frag_meta_t const * meta = mcaches[ OUT_EXEC ] + fd_mcache_line_idx( test_pack_seq, DEPTH );
    ulong seq = fd_frag_meta_seq_query( meta );
    if( fd_seq_lt( seq, test_pack_seq ) ) break;
    FD_TEST( seq==test_pack_seq ); /* never overrun */
    FD_TEST( test_pack_seq<test_report_cnt && meta->sig==FD_YUCACL_EXECUTED_TXN_LANDED );
    FD_TEST( ((uchar const *)fd_chunk_to_laddr_const( wksp, meta->chunk ))[ 0 ]==test_report_id[ test_pack_seq ] );
    test_pack_seq++;
  }
  fd_fseq_update( test_pack_fseq, test_pack_seq );
  FD_TEST( fd_log_wallclock()<test_deadline );
  return motor->expect_pack_idx==STEM_MB_CNT && test_pack_seq==test_report_cnt;
}

static void
test_stem_backpressure( void ) {
  test_motor_new( 1 );
  ctx->slot = LEADER_SLOT;

  /* The execle link: STEM_MB_CNT microblocks waiting, the first of 3
     Yuca transactions, the others of 5 */
  void *           in_mem    = fd_wksp_alloc_laddr( wksp, fd_mcache_align(), fd_mcache_footprint( STEM_IN_DEPTH, 0UL ), 1UL );
  fd_frag_meta_t * in_mcache = fd_mcache_join( fd_mcache_new( in_mem, STEM_IN_DEPTH, 0UL, 0UL ) );
  ulong            data_sz   = fd_dcache_req_data_sz( FD_EXECLE_POH_MTU, STEM_IN_DEPTH, 1UL, 1 );
  void *           dcache    = fd_dcache_join( fd_dcache_new( fd_wksp_alloc_laddr( wksp, fd_dcache_align(), fd_dcache_footprint( data_sz, 0UL ), 1UL ), data_sz, 0UL ) );
  FD_TEST( in_mcache && dcache );
  ctx->in[ IN_EXECLE ].chunk0 = fd_dcache_compact_chunk0( wksp, dcache );
  ctx->in[ IN_EXECLE ].wmark  = fd_dcache_compact_wmark ( wksp, dcache, FD_EXECLE_POH_MTU );
  ulong chunk = ctx->in[ IN_EXECLE ].chunk0;
  test_report_cnt = 0UL;
  for( ulong mb=0UL; mb<STEM_MB_CNT; mb++ ) {
    ulong      cnt = mb ? MAX_TXN_PER_MICROBLOCK : 3UL;
    fd_txn_p_t txns[ MAX_TXN_PER_MICROBLOCK ];
    for( ulong i=0UL; i<cnt; i++ ) {
      test_report_id[ test_report_cnt ] = (uchar)( 1UL+test_report_cnt );
      test_txn( &txns[ i ], test_report_id[ test_report_cnt ], 1, 1 );
      test_report_cnt++;
    }
    ulong sz = test_microblock( chunk, txns, cnt, NULL );
    fd_mcache_publish( in_mcache, STEM_IN_DEPTH, mb, fd_disco_execle_sig( LEADER_SLOT, (uint)mb ), chunk, sz, 0UL, 0UL, 0UL );
    chunk = fd_dcache_compact_next( chunk, sz, ctx->in[ IN_EXECLE ].chunk0, ctx->in[ IN_EXECLE ].wmark );
  }
  FD_TEST( test_report_cnt==3UL+(STEM_MB_CNT-1UL)*MAX_TXN_PER_MICROBLOCK );

  static uchar fseq_mem[ 2 ][ FD_FSEQ_FOOTPRINT ] __attribute__((aligned(FD_FSEQ_ALIGN)));
  test_in_fseq   = fd_fseq_join( fd_fseq_new( fseq_mem[ 0 ], 0UL ) );
  test_pack_fseq = fd_fseq_join( fd_fseq_new( fseq_mem[ 1 ], 0UL ) );
  FD_TEST( test_in_fseq && test_pack_fseq );
  test_pack_seq  = 0UL;
  fd_frag_meta_t const * in_mcaches[ 1 ] = { in_mcache };
  ulong *                in_fseqs  [ 1 ] = { test_in_fseq };
  ulong                  cons_out  [ 1 ] = { OUT_EXEC };
  ulong *                cons_fseq [ 1 ] = { test_pack_fseq };
  static ulong           slow;
  volatile ulong *       cons_slow [ 1 ] = { &slow };

  static uchar scratch[ 1UL<<16 ] __attribute__((aligned(FD_STEM_SCRATCH_ALIGN)));
  FD_TEST( stem_scratch_footprint( 1UL, OUT_CNT, 1UL )<=sizeof(scratch) );
  fd_rng_t _rng[1]; fd_rng_t * rng = fd_rng_join( fd_rng_new( _rng, 0U, 0UL ) );
  fd_stem_sleep_t sleep[ 1 ] = {{ .shmem = NULL }}; /* no sleep object: spin */

  test_pack_reads = 0;
  test_deadline   = 0L;
  stem_run1( 1UL, in_mcaches, in_fseqs, OUT_CNT, mcaches, 1UL, cons_out, cons_fseq, cons_slow,
             fd_motor_yucacl_burst( ctx->yucacl ), 128L*3000L /* motor's STEM_LAZY */, rng, scratch, ctx, sleep );
  FD_TEST( test_pack_reads );
  FD_TEST( ctx->expect_pack_idx==STEM_MB_CNT && test_pack_seq==test_report_cnt );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  /* A heap workspace: no locked memory */
  ulong  part_max = 256UL;
  ulong  data_max = 8UL<<20;
  void * mem      = aligned_alloc( FD_SHMEM_NORMAL_PAGE_SZ, fd_ulong_align_up( fd_wksp_footprint( part_max, data_max ), FD_SHMEM_NORMAL_PAGE_SZ ) );
  FD_TEST( mem );
  wksp = fd_wksp_join( fd_wksp_new( mem, "motor_yucacl", 1U, part_max, data_max ) );
  FD_TEST( wksp );
  static uchar metrics_mem[ FD_METRICS_FOOTPRINT( 1UL ) ] __attribute__((aligned(FD_METRICS_ALIGN)));
  fd_metrics_register( fd_metrics_join( fd_metrics_new( metrics_mem, 1UL ) ) );

  test_burst();
  test_block_unchanged();
  test_committed();
  test_held();
  test_stale();
  test_stem_backpressure();

  fd_wksp_delete( fd_wksp_leave( wksp ) );
  free( mem );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
