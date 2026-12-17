/* test_bundle_tile_yucacl: the bundle tile tees each Jito bundle to
   the yucacl tile (fd_bundle_tile_yucacl.h): one bundle_yucacl frag per
   bundle, its transactions in order, while pack gets them as before;
   relayer packets go to pack only, and so does a partial bundle; a
   bundle waits for the yucacl tile's credit; without bundle_yucacl
   nothing changes.  And the block
   engine's builder report goes to pack (yucacl_fee). */

#define FD_TILE_TEST
#include "fd_bundle_tile.c"
#include "proto/block_engine.pb.h"
#include "../../third_party/nanopb/pb_decode.h"
#include "../../third_party/nanopb/pb_encode.h"
#include <stdlib.h>

FD_IMPORT_BINARY( test_bundle_response, "src/disco/bundle/test_bundle_response.binpb" );

long
fd_bundle_now( fd_bundle_tile_t const * ctx ) {
  (void)ctx;
  return 1L;
}

#define DEPTH (4UL)

static fd_bundle_tile_t  ctx[1];
static fd_frag_meta_t *  mcache[ 2 ];
static ulong             seqs  [ 2 ];
static ulong             depths[ 2 ] = { 64UL, DEPTH };
static int               reliable[ 2 ];
static ulong             read_seq[ 2 ];
static fd_stem_context_t stem[1];
static ulong             yucacl_fseq;

static uchar verify_mem[ 64UL*FD_TPU_PARSED_MTU ]                                    __attribute__((aligned(FD_CHUNK_ALIGN)));
static uchar yucacl_mem[ (DEPTH+2UL)*(sizeof(fd_yucacl_bundle_t)+FD_CHUNK_SZ) ]     __attribute__((aligned(FD_CHUNK_ALIGN)));

/* push queues a transaction of the block engine, as the bundle client
   does: sig 1 and bundle_seq for a bundle's, sig 0 for a packet */

static void
push( ulong sig,
      ulong bundle_seq,
      ulong txn_idx,
      ulong bundle_txn_cnt ) {
  fd_bundle_pending_txn_t * txn = pending_txn_push_tail_nocopy( ctx->pending_txns );
  memset( txn, 0, sizeof(fd_bundle_pending_txn_t) );
  txn->payload_sz = (ushort)( 100UL+txn_idx );
  for( ulong b=0UL; b<txn->payload_sz; b++ ) txn->payload[ b ] = (uchar)( bundle_seq*31UL+txn_idx*7UL+b );
  txn->sig            = sig;
  txn->bundle_seq     = bundle_seq;
  txn->bundle_txn_cnt = bundle_txn_cnt;
  txn->commission = (uchar)bundle_seq;
  memset( txn->commission_pubkey, (int)bundle_seq, 32UL );
  txn->be_rx_delay_us   = (uint)( 1000UL+bundle_seq+txn_idx ); /* the client gives a bundle's transactions one value: the first's is teed */
  txn->first_seen_nanos = (long)( 5000UL+bundle_seq );
}

/* pb_sub finds the first field tag of s, a submessage, and returns it
   in sub */

static void
pb_sub( pb_istream_t * s,
        uint           tag,
        pb_istream_t * sub ) {
  pb_wire_type_t wt;
  uint32_t       t;
  bool           eof;
  for(;;) {
    FD_TEST( pb_decode_tag( s, &wt, &t, &eof ) );
    if( t==tag ) { FD_TEST( wt==PB_WT_STRING && pb_make_string_substream( s, sub ) ); return; }
    FD_TEST( pb_skip_field( s, wt ) );
  }
}

/* bundle queues the txn_cnt transactions of a bundle, as the client
   does once it counted them */

static void
bundle( ulong bundle_seq,
        ulong txn_cnt ) {
  for( ulong i=0UL; i<txn_cnt; i++ ) push( 1UL, bundle_seq, i, txn_cnt );
}

/* frags returns how many frags out idx published since the last call */

static ulong
frags( ulong idx ) {
  ulong cnt = seqs[ idx ]-read_seq[ idx ];
  read_seq[ idx ] = seqs[ idx ];
  return cnt;
}

static fd_yucacl_bundle_t const *
last_bundle( void ) {
  fd_frag_meta_t const * meta = mcache[ 1 ] + fd_mcache_line_idx( seqs[ 1 ]-1UL, DEPTH );
  FD_TEST( meta->sz==sizeof(fd_yucacl_bundle_t) );
  return fd_chunk_to_laddr_const( (fd_wksp_t *)yucacl_mem, meta->chunk );
}

static void
check_bundle( fd_yucacl_bundle_t const * b,
              ulong                      bundle_seq,
              ulong                      txn_cnt ) {
  FD_TEST( b->bundle_id==bundle_seq && b->txn_cnt==txn_cnt && b->commission==(uchar)bundle_seq );
  FD_TEST( b->be_rx_delay_us==(uint)( 1000UL+bundle_seq ) && b->rx_ns==(long)( 5000UL+bundle_seq ) );
  for( ulong i=0UL; i<32UL; i++ ) FD_TEST( b->commission_pubkey[ i ]==(uchar)bundle_seq );
  for( ulong t=0UL; t<txn_cnt; t++ ) {
    FD_TEST( b->txn[ t ].payload_sz==100UL+t );
    for( ulong i=0UL; i<b->txn[ t ].payload_sz; i++ ) FD_TEST( b->txn[ t ].payload[ i ]==(uchar)( bundle_seq*31UL+t*7UL+i ) );
  }
}

static int
credit( void ) {
  int poll_in = 1;
  int busy    = 0;
  after_credit( ctx, stem, &poll_in, &busy );
  return poll_in;
}

int
main( int     argc,
      char ** argv ) {
  (void)scratch_footprint; (void)next_deadline; (void)before_credit; (void)during_frag; (void)after_frag;
  (void)fd_bundle_tls_keylog; (void)populate_sock_filter_policy_fd_bundle_tile;
  fd_boot( &argc, &argv );

  memset( ctx, 0, sizeof(fd_bundle_tile_t) );
  fd_clock_tile_init( ctx->clock );
  void * deque_mem = aligned_alloc( pending_txn_align(), fd_ulong_align_up( pending_txn_footprint( 64UL ), pending_txn_align() ) );
  FD_TEST( deque_mem );
  ctx->pending_txns = pending_txn_join( pending_txn_new( deque_mem, 64UL ) );
  FD_TEST( ctx->pending_txns );
  for( ulong i=0UL; i<2UL; i++ ) {
    void * mem = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( depths[ i ], 0UL ) );
    FD_TEST( mem );
    mcache[ i ] = fd_mcache_join( fd_mcache_new( mem, depths[ i ], 0UL, 0UL ) );
    FD_TEST( mcache[ i ] );
  }
  *stem = (fd_stem_context_t){ .mcaches = mcache, .seqs = seqs, .depths = depths, .out_reliable = reliable };
  ctx->verify_out = (fd_bundle_out_ctx_t){ .idx = 0UL, .mem = (fd_wksp_t *)verify_mem, .wmark = ( sizeof(verify_mem)-FD_TPU_PARSED_MTU )/FD_CHUNK_SZ };
  ctx->plugin_out = (fd_bundle_out_ctx_t){ .idx = ULONG_MAX };

  /* Without bundle_yucacl: pack only */
  ctx->yucacl_out = (fd_bundle_out_ctx_t){ .idx = ULONG_MAX };
  bundle( 1UL, 2UL );
  FD_TEST( !credit() ); /* it drained: no polling this round, as stock */
  FD_TEST( frags( 0UL )==2UL && pending_txn_empty( ctx->pending_txns ) );

  /* With it: a bundle is teed whole, once, and goes to pack; a packet
     goes to pack only */
  ctx->yucacl_out  = (fd_bundle_out_ctx_t){ .idx = 1UL, .mem = (fd_wksp_t *)yucacl_mem, .wmark = ( sizeof(yucacl_mem)-sizeof(fd_yucacl_bundle_t) )/FD_CHUNK_SZ };
  yucacl_fseq      = ULONG_MAX; /* the boot value */
  ctx->yucacl_fseq = &yucacl_fseq;
  bundle( 7UL, 3UL );
  push( 0UL, 0UL, 0UL, 0UL );
  bundle( 8UL, 5UL );
  FD_TEST( !credit() );
  FD_TEST( frags( 1UL )==1UL && frags( 0UL )==3UL );
  check_bundle( last_bundle(), 7UL, 3UL );
  FD_TEST( !credit() );
  FD_TEST( frags( 1UL )==0UL && frags( 0UL )==1UL );
  FD_TEST( !credit() );
  FD_TEST( frags( 1UL )==1UL && frags( 0UL )==5UL );
  check_bundle( last_bundle(), 8UL, 5UL );
  FD_TEST( pending_txn_empty( ctx->pending_txns ) );

  /* Once the yucacl tile has not read the last DEPTH frags, a bundle
     waits, for pack too, spinning, until it reads one */
  yucacl_fseq = 2UL; /* it read bundles 7 and 8 */
  for( ulong id=10UL; id<10UL+DEPTH; id++ ) { bundle( id, 1UL ); FD_TEST( !credit() ); }
  FD_TEST( frags( 1UL )==DEPTH && frags( 0UL )==DEPTH );
  bundle( 20UL, 2UL );
  FD_TEST( !credit() );
  FD_TEST( frags( 1UL )==0UL && frags( 0UL )==0UL && pending_txn_cnt( ctx->pending_txns )==2UL );
  yucacl_fseq = 3UL;
  FD_TEST( !credit() );
  FD_TEST( frags( 1UL )==1UL && frags( 0UL )==2UL );
  check_bundle( last_bundle(), 20UL, 2UL );

  /* A packet does not wait for the yucacl tile */
  push( 0UL, 0UL, 0UL, 0UL );
  FD_TEST( !credit() );
  FD_TEST( frags( 1UL )==0UL && frags( 0UL )==1UL );

  /* A partial bundle (the client skipped a packet it counted: empty,
     oversize, or one it could not decode) goes to pack only, which
     never completes it */
  yucacl_fseq = seqs[ 1 ];
  push( 1UL, 30UL, 0UL, 3UL ); push( 1UL, 30UL, 1UL, 3UL );
  FD_TEST( !credit() );
  FD_TEST( frags( 1UL )==0UL && frags( 0UL )==2UL && pending_txn_empty( ctx->pending_txns ) );
  bundle( 31UL, 2UL );
  FD_TEST( !credit() );
  FD_TEST( frags( 1UL )==1UL && frags( 0UL )==2UL );
  check_bundle( last_bundle(), 31UL, 2UL );

  /* The builder report: none before the first, then each valid one */
  static fd_yucacl_fee_t fee;
  ctx->yucacl_fee = &fee;
  uchar pk[ 32 ];
  ulong commission;
  long  valid_until;
  FD_TEST( !fd_yucacl_fee_read( &fee, pk, &commission, &valid_until ) );
  uchar want[ 32 ];
  for( ulong i=0UL; i<32UL; i++ ) want[ i ] = (uchar)( 0x40+i );
  block_engine_BlockBuilderFeeInfoResponse resp = block_engine_BlockBuilderFeeInfoResponse_init_default;
  fd_base58_encode_32( want, NULL, resp.pubkey );
  uchar pb[ 128 ];
  for( ulong c=7UL; c<=101UL; c+=94UL ) { /* 101 is out of range: no report */
    resp.commission = c;
    pb_ostream_t os = pb_ostream_from_buffer( pb, sizeof(pb) );
    FD_TEST( pb_encode( &os, &block_engine_BlockBuilderFeeInfoResponse_msg, &resp ) );
    fd_bundle_client_grpc_rx_msg( ctx, pb, os.bytes_written, FD_BUNDLE_CLIENT_REQ_Bundle_GetBlockBuilderFeeInfo );
    FD_TEST( fd_yucacl_fee_read( &fee, pk, &commission, &valid_until ) );
    FD_TEST( fd_memeq( pk, want, 32UL ) && commission==7UL && valid_until==1L+(long)300e9 && fee.seq==2UL );
  }

  /* The client stamps a bundle's transactions with the delay of the
     message that carried it, the one it samples into
     MessageRxDelayNanos: here 2.5 ms after the Block Engine's
     timestamp.  A packet queued before has none. */
  pb_istream_t is = pb_istream_from_buffer( test_bundle_response, test_bundle_response_sz );
  pb_istream_t uuid, bndl, hdr, tsb;
  pb_sub( &is,   block_engine_SubscribeBundlesResponse_bundles_tag, &uuid );
  pb_sub( &uuid, bundle_BundleUuid_bundle_tag,                      &bndl );
  pb_sub( &bndl, bundle_Bundle_header_tag,                          &hdr  );
  pb_sub( &hdr,  shared_Header_ts_tag,                              &tsb  );
  google_protobuf_Timestamp ts = google_protobuf_Timestamp_init_zero;
  FD_TEST( pb_decode( &tsb, &google_protobuf_Timestamp_msg, &ts ) && ts.seconds>0L );
  FD_TEST( pending_txn_empty( ctx->pending_txns ) );
  push( 0UL, 0UL, 0UL, 0UL );
  pending_txn_peek_tail( ctx->pending_txns )->be_rx_delay_us = 0U;
  ctx->builder_info_avail = 1;
  ctx->cached_ts          = ts.seconds*(long)1e9+(long)ts.nanos+2500000L;
  fd_bundle_client_grpc_rx_msg( ctx, test_bundle_response, test_bundle_response_sz, FD_BUNDLE_CLIENT_REQ_Bundle_SubscribeBundles );
  FD_TEST( pending_txn_cnt( ctx->pending_txns )>1UL && !pending_txn_peek_head( ctx->pending_txns )->be_rx_delay_us );
  fd_bundle_pending_txn_t const * first = pending_txn_peek_index( ctx->pending_txns, 1UL );
  FD_TEST( first->sig==1UL && first->bundle_txn_cnt>=1UL );
  for( ulong i=0UL; i<first->bundle_txn_cnt; i++ ) {
    fd_bundle_pending_txn_t const * txn = pending_txn_peek_index( ctx->pending_txns, 1UL+i );
    FD_TEST( txn->sig==1UL && txn->bundle_seq==first->bundle_seq && txn->be_rx_delay_us==2500U );
  }

  free( pending_txn_delete( pending_txn_leave( ctx->pending_txns ) ) );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
