/* test_dedup_tile_yucacl: the Yuca builder's transactions in the
   dedup tile (fd_dedup_tile_yucacl.c).  They skip the signature tcache
   and all go to resolv:0 (sig 1); an atomic batch with a member twice
   has the second published with preprocess_failed and the rest
   dropped, as is the rest of a batch a member of which failed
   upstream. */

#define FD_TILE_TEST
#include "fd_dedup_tile.c"
#include "../yucacl/test_yucacl_txn_m.h"
#include <stdlib.h>

#define DEPTH (64UL)

static fd_dedup_ctx_t    ctx[1];
static fd_frag_meta_t *  mcache[1];
static ulong             seqs[1];
static ulong             depths[1] = { DEPTH };
static int               reliable[1];
static fd_stem_context_t stem[1];
static ulong             read_seq;

static uchar in_mem [ 2UL*FD_TPU_PARSED_MTU ]   __attribute__((aligned(FD_CHUNK_ALIGN)));
static uchar out_mem[ DEPTH*FD_TPU_PARSED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));

/* frag runs a frag of verify through during_frag and after_frag and
   returns what dedup published, NULL if nothing */

static fd_txn_m_t const *
frag( fd_txn_m_t const * src ) {
  ulong sz = fd_txn_m_realized_footprint( src, 1, 0 );
  fd_memcpy( in_mem, src, sz );
  during_frag( ctx, 0UL, 0UL, 0UL, 0UL, sz, 0UL );
  after_frag ( ctx, 0UL, 0UL, 0UL, sz, 0UL, 0UL, stem );
  if( seqs[ 0 ]==read_seq ) return NULL;
  FD_TEST( seqs[ 0 ]==read_seq+1UL );
  fd_frag_meta_t const * meta = mcache[ 0 ] + fd_mcache_line_idx( read_seq++, DEPTH );
  FD_TEST( meta->sig==1UL ); /* to resolv:0 */
  return fd_chunk_to_laddr_const( (fd_wksp_t *)out_mem, meta->chunk );
}

/* yucacl: the builder's transaction tag, member batch_idx of seq_id;
   failed: verify failed it */

static fd_txn_m_t const *
yucacl( uchar tag, uint seq_id, uchar txn_cnt, uchar batch_idx, int atomic, int failed ) {
  static uchar buf[ FD_TPU_PARSED_MTU ] __attribute__((aligned(alignof(fd_txn_m_t))));
  fd_txn_m_t * txnm = (fd_txn_m_t *)buf;
  test_yucacl_txn_m( txnm, tag, 0, seq_id, txn_cnt, batch_idx, atomic );
  if( failed ) {
    txnm->yucacl.preprocess_failed = 1U;
    txnm->txn_t_sz = (ushort)fd_txn_footprint( 0UL, 0UL );
    memset( fd_txn_m_txn_t( txnm ), 0, txnm->txn_t_sz );
  }
  return frag( txnm );
}

static fd_txn_m_t const *
be( uchar tag, ulong bundle_id, ulong txn_cnt ) {
  static uchar buf[ FD_TPU_PARSED_MTU ] __attribute__((aligned(alignof(fd_txn_m_t))));
  fd_txn_m_t * txnm = (fd_txn_m_t *)buf;
  test_be_txn_m( txnm, tag, bundle_id, txn_cnt );
  return frag( txnm );
}

static void check_ok    ( fd_txn_m_t const * t ) { FD_TEST( t && !t->yucacl.preprocess_failed ); }
static void check_failed( fd_txn_m_t const * t ) { FD_TEST( t &&  t->yucacl.preprocess_failed ); }

int
main( int     argc,
      char ** argv ) {
  (void)privileged_init; (void)unprivileged_init; (void)populate_allowed_seccomp; (void)populate_allowed_fds;
  (void)metrics_write; (void)scratch_footprint;
  fd_boot( &argc, &argv );

  ctx->in_kind[ 0 ] = IN_KIND_VERIFY;
  ctx->in[ 0 ]      = (fd_dedup_in_ctx_t){ .mem = (fd_wksp_t *)in_mem, .chunk0 = 0UL, .wmark = 0UL, .mtu = FD_TPU_PARSED_MTU };
  ctx->out_mem      = (fd_wksp_t *)out_mem;
  ctx->out_chunk0   = 0UL;
  ctx->out_chunk    = 0UL;
  ctx->out_wmark    = ( sizeof(out_mem)-FD_TPU_PARSED_MTU )/FD_CHUNK_SZ;

  void * mem = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( DEPTH, 0UL ) );
  FD_TEST( mem );
  mcache[ 0 ] = fd_mcache_join( fd_mcache_new( mem, DEPTH, 0UL, 0UL ) );
  *stem = (fd_stem_context_t){ .mcaches = mcache, .seqs = seqs, .depths = depths, .out_reliable = reliable };

  /* during_frag warms the tcache map slot of every parsed transaction,
     the builder's too: the tcache is set up as unprivileged_init does */
  void * tmem = aligned_alloc( fd_tcache_align(), fd_tcache_footprint( DEPTH, 0UL ) );
  FD_TEST( tmem );
  fd_tcache_t * tcache = fd_tcache_join( fd_tcache_new( tmem, DEPTH, 0UL ) );
  FD_TEST( tcache );
  ctx->tcache_depth   = fd_tcache_depth       ( tcache );
  ctx->tcache_map_cnt = fd_tcache_map_cnt     ( tcache );
  ctx->tcache_sync    = fd_tcache_oldest_laddr( tcache );
  ctx->tcache_ring    = fd_tcache_ring_laddr  ( tcache );
  ctx->tcache_map     = fd_tcache_map_laddr   ( tcache );

  /* The builder may send a transaction again: no tcache */
  check_ok( yucacl( 1, 10U, 1, 0, 0, 0 ) );
  check_ok( yucacl( 1, 11U, 1, 0, 0, 0 ) );

  /* A member twice in an atomic batch: the second fails, the rest of
     the batch is dropped */
  check_ok    ( yucacl( 2, 20U, 3, 0, 1, 0 ) );
  check_failed( yucacl( 2, 20U, 3, 1, 1, 0 ) );
  FD_TEST( !yucacl( 3, 20U, 3, 2, 1, 0 ) );
  FD_TEST( ctx->metrics.dedup_tile_result[ FD_METRICS_ENUM_DEDUP_RESULT_V_DUPLICATE_IDX ]==1UL );

  /* Sent again from its first member, the batch starts over */
  check_ok( yucacl( 2, 20U, 2, 0, 1, 0 ) );
  check_ok( yucacl( 3, 20U, 2, 1, 1, 0 ) );

  /* A member verify failed goes on, the rest of its batch does not */
  check_ok    ( yucacl( 4, 30U, 3, 0, 1, 0 ) );
  check_failed( yucacl( 5, 30U, 3, 1, 1, 1 ) );
  FD_TEST( !yucacl( 6, 30U, 3, 2, 1, 0 ) );

  /* All five members of a batch are compared */
  check_ok( yucacl( 7, 40U, 5, 0, 1, 0 ) );
  for( uchar i=1; i<4; i++ ) check_ok( yucacl( (uchar)(7+i), 40U, 5, i, 1, 0 ) );
  check_failed( yucacl( 9, 40U, 5, 4, 1, 0 ) );

  /* The residual of one shared state: a Block Engine bundle member
     between two members of a batch resets the batch's signatures, so a
     member twice is not caught here.  The batch reaches execution
     whole and fails there: the runtime refuses a bundle member whose
     message an earlier member carried (ALREADY_PROCESSED, or the
     nonce the earlier one advanced), and the batch reverts. */
  check_ok( yucacl( 12, 50U, 2, 0, 1, 0 ) );
  check_ok( be    ( 13, 51UL, 1UL ) );
  check_ok( yucacl( 12, 50U, 2, 1, 1, 0 ) );

  free( fd_tcache_delete( fd_tcache_leave( tcache ) ) );
  free( fd_mcache_delete( fd_mcache_leave( mcache[ 0 ] ) ) );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
