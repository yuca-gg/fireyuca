/* test_event_tile_yucacl: with development.event.report_transactions
   the event tile skips the Yuca builder's transactions on
   dedup_resolv, before reserving a circq slot or an event id, instead of
   aborting on their source; other sources are still reported. */

#include "fd_event_tile.c"

#include <stdlib.h>

static uchar           in_mem[ 4096UL ] __attribute__((aligned(FD_CHUNK_ALIGN)));
static fd_event_tile_t ctx[ 1 ];

static void
deliver( uchar source_tpu ) {
  memset( in_mem, 0, sizeof(in_mem) );
  fd_txn_m_t * txnm = (fd_txn_m_t *)in_mem;
  txnm->payload_sz = 8;
  txnm->source_tpu = source_tpu;
  memset( fd_txn_m_payload( txnm ), 0xAB, 8UL );
  ctx->chunk = 0UL;
  after_frag( ctx, 0UL, 0UL, 0UL, sizeof(fd_txn_m_t)+8UL, 0UL, 0UL, NULL );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  ulong  circq_sz  = 1UL<<20;
  void * circq_mem = aligned_alloc( FD_CIRCQ_ALIGN, fd_ulong_align_up( fd_circq_footprint( circq_sz ), FD_CIRCQ_ALIGN ) );
  FD_TEST( circq_mem );
  ctx->circq = fd_circq_join( fd_circq_new( circq_mem, circq_sz ) );
  FD_TEST( ctx->circq );

  /* The txn path only reserves an event id, a counter: zeroed is enough. */
  ulong  client_sz  = fd_ulong_align_up( fd_event_client_footprint( GRPC_BUF_MAX ), fd_event_client_align() );
  void * client_mem = aligned_alloc( fd_event_client_align(), client_sz );
  FD_TEST( client_mem );
  memset( client_mem, 0, client_sz );
  ctx->client = (fd_event_client_t *)client_mem;

  fd_clock_tile_init( ctx->clock );
  ctx->in_cnt       = 1UL;
  ctx->in_kind[ 0 ] = IN_KIND_DEDUP;
  ctx->in[ 0 ]      = (fd_event_tile_in_t){ .mem = (fd_wksp_t *)in_mem, .mtu = FD_TPU_PARSED_MTU, .chunk0 = 0UL, .wmark = 0UL };

  deliver( (uchar)FD_TXN_M_TPU_SOURCE_YUCA );
  FD_TEST( !ctx->circq->cnt );
  FD_TEST( !ctx->circq->cursor_push_seq );

  deliver( (uchar)FD_TXN_M_TPU_SOURCE_QUIC );
  FD_TEST( ctx->circq->cnt==1UL );
  deliver( (uchar)FD_TXN_M_TPU_SOURCE_BUNDLE );
  FD_TEST( ctx->circq->cnt==2UL );

  free( client_mem );
  free( fd_circq_delete( fd_circq_leave( ctx->circq ) ) );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
