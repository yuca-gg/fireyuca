/* test_resolv_tile_yucacl: the Yuca builder's transactions in the
   resolv tile (fd_resolv_tile_yucacl.c).  None is dropped nor stashed
   for its blockhash (the execution bank decides); one whose lookup
   tables do not resolve is published with preprocess_failed and the
   rest of its atomic batch dropped, as is the rest of a batch a member
   of which failed upstream. */

#define FD_TILE_TEST
#include "fd_resolv_tile.c"
#include "../../disco/yucacl/test_yucacl_txn_m.h"
#include <stdlib.h>
#include <sys/mman.h>

#define DEPTH (64UL)

static fd_resolv_ctx_t * ctx;
static fd_frag_meta_t *  mcache[1];
static ulong             seqs[1];
static ulong             depths[1] = { DEPTH };
static int               reliable[1];
static fd_stem_context_t stem[1];
static ulong             read_seq;
static ulong             pub_sig;
static uchar             metrics_scratch[ FD_METRICS_FOOTPRINT( 0UL ) ] __attribute__((aligned(FD_METRICS_ALIGN)));

static uchar in_mem [ 2UL*FD_TPU_PARSED_MTU ]   __attribute__((aligned(FD_CHUNK_ALIGN)));
static uchar out_mem[ DEPTH*FD_TPU_PARSED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));

static fd_txn_m_t const *
frag( fd_txn_m_t const * src ) {
  ulong sz = fd_txn_m_realized_footprint( src, 1, 0 );
  fd_memcpy( in_mem, src, sz );
  during_frag( ctx, 0UL, 0UL, 1UL, 0UL, sz, 0UL );
  after_frag ( ctx, 0UL, 0UL, 1UL, sz, 0UL, 0UL, stem );
  if( seqs[ 0 ]==read_seq ) return NULL;
  FD_TEST( seqs[ 0 ]==read_seq+1UL );
  fd_frag_meta_t const * meta = mcache[ 0 ] + fd_mcache_line_idx( read_seq++, DEPTH );
  pub_sig = meta->sig;
  return fd_chunk_to_laddr_const( (fd_wksp_t *)out_mem, meta->chunk );
}

/* yucacl: the builder's transaction tag (its blockhash is 32 bytes of
   tag), with a lookup table if alt; failed: failed upstream */

static fd_txn_m_t const *
yucacl( uchar tag, int alt, uint seq_id, uchar txn_cnt, uchar batch_idx, int atomic, int failed ) {
  static uchar buf[ FD_TPU_PARSED_MTU ] __attribute__((aligned(alignof(fd_txn_m_t))));
  fd_txn_m_t * txnm = (fd_txn_m_t *)buf;
  test_yucacl_txn_m( txnm, tag, alt, seq_id, txn_cnt, batch_idx, atomic );
  if( failed ) {
    txnm->yucacl.preprocess_failed = 1U;
    txnm->txn_t_sz = (ushort)fd_txn_footprint( 0UL, 0UL );
    memset( fd_txn_m_txn_t( txnm ), 0, txnm->txn_t_sz );
  }
  return frag( txnm );
}

static void check_ok    ( fd_txn_m_t const * t ) { FD_TEST( t && !t->yucacl.preprocess_failed ); }
static void check_failed( fd_txn_m_t const * t ) { FD_TEST( t &&  t->yucacl.preprocess_failed ); }

int
main( int     argc,
      char ** argv ) {
  (void)privileged_init; (void)unprivileged_init; (void)populate_allowed_seccomp; (void)populate_allowed_fds;
  (void)metrics_write; (void)scratch_footprint; (void)before_frag; (void)after_credit;
  fd_boot( &argc, &argv );
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) );

  /* The blockhash rings are large: lazily mapped zero pages, only the
     few entries used get touched */
  ctx = mmap( NULL, sizeof(fd_resolv_ctx_t), PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0 );
  FD_TEST( ctx!=MAP_FAILED );
  ulong chain_cnt = map_chain_cnt_est( 16UL );
  void * map_mem0 = aligned_alloc( map_align(), fd_ulong_align_up( map_footprint( chain_cnt ), map_align() ) );
  void * map_mem1 = aligned_alloc( map_align(), fd_ulong_align_up( map_footprint( chain_cnt ), map_align() ) );
  FD_TEST( map_mem0 && map_mem1 );
  ctx->blockhash_map       = map_join( map_new( map_mem0, chain_cnt, 1UL ) );
  ctx->nonce_blockhash_map = map_join( map_new( map_mem1, chain_cnt, 2UL ) );
  ctx->completed_block_height = 200UL;
  ctx->in[ 0 ]   = (fd_resolv_in_ctx_t){ .kind = IN_KIND_DEDUP, .mem = (fd_wksp_t *)in_mem, .mtu = FD_TPU_PARSED_MTU };
  *ctx->out_pack = (fd_resolv_out_ctx_t){ .mem = (fd_wksp_t *)out_mem, .wmark = ( sizeof(out_mem)-FD_TPU_PARSED_MTU )/FD_CHUNK_SZ };

  void * mem = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( DEPTH, 0UL ) );
  FD_TEST( mem );
  mcache[ 0 ] = fd_mcache_join( fd_mcache_new( mem, DEPTH, 0UL, 0UL ) );
  *stem = (fd_stem_context_t){ .mcaches = mcache, .seqs = seqs, .depths = depths, .out_reliable = reliable };

  /* Blockhash 0x11.. is known, at block height 10: expired for stock
     resolv (10+151<200) */
  blockhash_map_t * e = ctx->blockhash_ring;
  memset( e->key.b, 0x11, 32UL );
  e->slot         = 10UL;
  e->block_height = 10UL;
  map_ele_insert( ctx->blockhash_map, e, ctx->blockhash_ring );

  /* An unknown blockhash: published, not stashed, at the completed
     block height */
  check_ok( yucacl( 0x22, 0, 10U, 1, 0, 0, 0 ) );
  FD_TEST( pub_sig==200UL && !ctx->metrics.stash_inserted );

  /* An expired one: published at its block height, not dropped */
  check_ok( yucacl( 0x11, 0, 11U, 1, 0, 0, 0 ) );
  FD_TEST( pub_sig==10UL && !ctx->metrics.txn_dropped[ FD_METRICS_ENUM_RESOLV_TXN_DROP_REASON_V_BLOCKHASH_EXPIRED_IDX ] );

  /* A lookup table and no bank yet: the member fails, the rest of its
     batch is dropped */
  check_ok    ( yucacl( 0x23, 0, 20U, 3, 0, 1, 0 ) );
  check_failed( yucacl( 0x24, 1, 20U, 3, 1, 1, 0 ) );
  FD_TEST( !yucacl( 0x25, 0, 20U, 3, 2, 1, 0 ) );

  /* Sent again from its first member, the batch starts over */
  check_ok( yucacl( 0x23, 0, 20U, 2, 0, 1, 0 ) );
  check_ok( yucacl( 0x25, 0, 20U, 2, 1, 1, 0 ) );

  /* A member failed upstream goes on, the rest of its batch does not */
  check_failed( yucacl( 0x26, 0, 30U, 2, 0, 1, 1 ) );
  FD_TEST( !yucacl( 0x27, 0, 30U, 2, 1, 1, 0 ) );

  /* The residual of one failure state shared with Block Engine
     bundles: a bundle member between two members of a batch resets it,
     and the member after the failed one is published.  Pack has
     answered the batch from the failed member and drops the rest
     (test_pack_tile_yucacl). */
  static uchar be_buf[ FD_TPU_PARSED_MTU ] __attribute__((aligned(alignof(fd_txn_m_t))));
  check_failed( yucacl( 0x2a, 1, 40U, 2, 0, 1, 0 ) );
  test_be_txn_m( (fd_txn_m_t *)be_buf, 0x2b, 41UL, 1UL );
  FD_TEST( frag( (fd_txn_m_t *)be_buf ) );
  check_ok( yucacl( 0x2c, 0, 40U, 2, 1, 1, 0 ) );

  /* A single transaction batch with a lookup table and no bank fails
     alone */
  check_failed( yucacl( 0x28, 1, 31U, 1, 0, 0, 0 ) );
  check_ok    ( yucacl( 0x29, 0, 32U, 1, 0, 0, 0 ) );

  free( fd_mcache_delete( fd_mcache_leave( mcache[ 0 ] ) ) );
  free( map_delete( map_leave( ctx->blockhash_map ) ) );
  free( map_delete( map_leave( ctx->nonce_blockhash_map ) ) );
  FD_TEST( !munmap( ctx, sizeof(fd_resolv_ctx_t) ) );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
