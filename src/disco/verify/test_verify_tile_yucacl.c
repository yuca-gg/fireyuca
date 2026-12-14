/* test_verify_tile_yucacl: the Yuca builder's transactions in the
   verify tile (fd_verify_tile_yucacl.c).  They skip the signature
   tcache; one that fails is published with preprocess_failed and its
   parsed form zeroed, and the rest of its atomic batch is dropped; a
   batch sent again starts over.  Block Engine bundles and builder
   batches share the failure tracking, under disjoint ids. */

#define FD_TILE_TEST
#include "fd_verify_tile.c"
#include "../yucacl/test_yucacl_txn_m.h"
#include <stdlib.h>

#define IN_YUCACL (0UL)
#define IN_BUNDLE (1UL)
#define DEPTH     (64UL)

static fd_verify_ctx_t   ctx[1];
static fd_sha512_t       shas[ FD_TXN_SIG_MAX ];
static fd_frag_meta_t *  mcache[1];
static ulong             seqs[1];
static ulong             depths[1] = { DEPTH };
static int               reliable[1];
static fd_stem_context_t stem[1];
static ulong             read_seq;

static uchar in_mem [ 2UL*FD_TPU_PARSED_MTU ]     __attribute__((aligned(FD_CHUNK_ALIGN)));
static uchar out_mem[ DEPTH*FD_TPU_PARSED_MTU ]   __attribute__((aligned(FD_CHUNK_ALIGN)));

/* frag runs one frag of in_idx through during_frag and after_frag, as
   the stem does, and returns the transaction verify published, NULL if
   none */

static fd_txn_m_t const *
frag( ulong              in_idx,
      fd_txn_m_t const * src ) {
  ulong sz = fd_txn_m_realized_footprint( src, in_idx==IN_YUCACL, 0 );
  fd_memcpy( in_mem, src, sz );
  during_frag( ctx, in_idx, 0UL, 0UL, 0UL, sz, 0UL );
  after_frag ( ctx, in_idx, 0UL, 0UL, sz, 0UL, 0UL, stem );
  if( seqs[ 0 ]==read_seq ) return NULL;
  FD_TEST( seqs[ 0 ]==read_seq+1UL );
  fd_frag_meta_t const * meta = mcache[ 0 ] + fd_mcache_line_idx( read_seq++, DEPTH );
  FD_TEST( meta->sig==0UL );
  return fd_chunk_to_laddr_const( (fd_wksp_t *)out_mem, meta->chunk );
}

static fd_txn_m_t const *
yucacl( uchar tag, uint seq_id, uchar txn_cnt, uchar batch_idx, int atomic, int bad_sig ) {
  static uchar buf[ FD_TPU_PARSED_MTU ] __attribute__((aligned(alignof(fd_txn_m_t))));
  fd_txn_m_t * txnm = (fd_txn_m_t *)buf;
  test_yucacl_txn_m( txnm, tag, 0, seq_id, txn_cnt, batch_idx, atomic );
  if( bad_sig ) fd_txn_m_payload( txnm )[ 1 ] ^= 1;
  return frag( IN_YUCACL, txnm );
}

static fd_txn_m_t const *
be( uchar tag, ulong bundle_id, ulong txn_cnt, int bad_sig ) {
  static uchar buf[ FD_TPU_PARSED_MTU ] __attribute__((aligned(alignof(fd_txn_m_t))));
  fd_txn_m_t * txnm = (fd_txn_m_t *)buf;
  test_be_txn_m( txnm, tag, bundle_id, txn_cnt );
  if( bad_sig ) fd_txn_m_payload( txnm )[ 1 ] ^= 1;
  return frag( IN_BUNDLE, txnm );
}

static void
check_ok( fd_txn_m_t const * t ) {
  FD_TEST( t && t->txn_t_sz && fd_txn_m_txn_t_const( t )->signature_cnt==1 );
  if( t->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA ) FD_TEST( !t->yucacl.preprocess_failed );
}

static void
check_failed( fd_txn_m_t const * t ) {
  FD_TEST( t && t->yucacl.preprocess_failed && t->txn_t_sz==fd_txn_footprint( 0UL, 0UL ) );
  uchar const * parsed = (uchar const *)fd_txn_m_txn_t_const( t );
  for( ulong i=0UL; i<t->txn_t_sz; i++ ) FD_TEST( !parsed[ i ] );
}

int
main( int     argc,
      char ** argv ) {
  (void)privileged_init; (void)unprivileged_init; (void)populate_allowed_seccomp; (void)populate_allowed_fds;
  fd_boot( &argc, &argv );

  for( ulong i=0UL; i<FD_TXN_SIG_MAX; i++ ) ctx->sha[ i ] = fd_sha512_join( fd_sha512_new( &shas[ i ] ) );
  void * cache_mem = aligned_alloc( fd_ed25519_cache_align(), fd_ulong_align_up( fd_ed25519_cache_footprint( FD_VERIFY_ED25519_CACHE_ENT_CNT ), fd_ed25519_cache_align() ) );
  FD_TEST( cache_mem );
  ctx->ed25519_cache = fd_ed25519_cache_join( fd_ed25519_cache_new( cache_mem, FD_VERIFY_ED25519_CACHE_ENT_CNT, 42UL ) );
  FD_TEST( ctx->ed25519_cache );
  ctx->in_kind[ IN_YUCACL ] = IN_KIND_YUCACL;
  ctx->in_kind[ IN_BUNDLE ] = IN_KIND_BUNDLE;
  for( ulong i=0UL; i<2UL; i++ ) ctx->in[ i ] = (fd_verify_in_ctx_t){ .mem = (fd_wksp_t *)in_mem, .chunk0 = 0UL, .wmark = 0UL };
  ctx->out_mem    = (fd_wksp_t *)out_mem;
  ctx->out_chunk0 = 0UL;
  ctx->out_chunk  = 0UL;
  ctx->out_wmark  = ( sizeof(out_mem)-FD_TPU_PARSED_MTU )/FD_CHUNK_SZ;

  void * mem = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( DEPTH, 0UL ) );
  FD_TEST( mem );
  mcache[ 0 ] = fd_mcache_join( fd_mcache_new( mem, DEPTH, 0UL, 0UL ) );
  *stem = (fd_stem_context_t){ .mcaches = mcache, .seqs = seqs, .depths = depths, .out_reliable = reliable };

  /* A single transaction batch: published, and again when the builder
     sends it again (no signature tcache) */
  check_ok( yucacl( 1, 10U, 1, 0, 0, 0 ) );
  check_ok( yucacl( 1, 11U, 1, 0, 0, 0 ) );
  check_failed( yucacl( 2, 12U, 1, 0, 0, 1 ) );

  /* An atomic batch whose second member fails: the first and the
     failed one go to pack, which answers the batch; the third is
     dropped */
  check_ok    ( yucacl( 3, 20U, 3, 0, 1, 0 ) );
  check_failed( yucacl( 4, 20U, 3, 1, 1, 1 ) );
  FD_TEST( !yucacl( 5, 20U, 3, 2, 1, 0 ) );

  /* The builder sends the same seq_id again: a new batch from its first
     member */
  check_ok( yucacl( 3, 20U, 3, 0, 1, 0 ) );
  check_ok( yucacl( 4, 20U, 3, 1, 1, 0 ) );
  check_ok( yucacl( 5, 20U, 3, 2, 1, 0 ) );

  /* A Block Engine bundle whose id equals a batch's seq_id+1 is another
     group: its failure drops neither the batch's members nor the
     bundle's failure the batch's */
  FD_TEST( !be( 6, 31UL, 2UL, 1 ) );
  check_ok( yucacl( 7, 30U, 2, 1, 1, 0 ) ); /* batch 30's second member, group (1<<63)|31 */
  check_ok( be( 8, 31UL, 2UL, 0 ) );        /* the residual for the bundle: stock verify drops it;
                                               pack never gets the bundle whole and cancels it */

  /* The residual of one shared state: interleaved, a batch's member
     after a failed one is verified and published again.  Pack has
     already answered the batch from the failed member and drops the
     rest (test_pack_tile_yucacl), so nothing of it executes. */
  check_failed( yucacl( 9,  40U, 2, 0, 1, 1 ) );
  check_ok    ( be    ( 10, 41UL, 1UL, 0 ) );
  check_ok    ( yucacl( 11, 40U, 2, 1, 1, 0 ) );

  /* Without the interleaving, as above: dropped */
  check_failed( yucacl( 12, 50U, 2, 0, 1, 1 ) );
  FD_TEST( !yucacl( 13, 50U, 2, 1, 1, 0 ) );

  free( fd_mcache_delete( fd_mcache_leave( mcache[ 0 ] ) ) );
  free( fd_ed25519_cache_delete( fd_ed25519_cache_leave( ctx->ed25519_cache ) ) );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
