/* Runs test_replay_tile's leader tests that check the parent a
   became_leader frag names, on a heap workspace: upstream's main needs
   gigantic pages, or locked memory when the pages are normal. */

int test_replay_tile_main( int argc, char ** argv );
#define main test_replay_tile_main
#include "test_replay_tile.c"
#undef main

#include <stdlib.h> /* aligned_alloc */

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  ulong const mem_req       = 256UL<<20;
  ulong       wksp_part_max = fd_wksp_part_max_est( mem_req, 1UL<<20 );
  ulong       wksp_data_max = fd_wksp_data_max_est( mem_req, wksp_part_max );
  void *      wksp_mem      = aligned_alloc( FD_SHMEM_NORMAL_PAGE_SZ, mem_req ); FD_TEST( wksp_mem );
  fd_wksp_t * wksp          = fd_wksp_join( fd_wksp_new( wksp_mem, "wksp", 1U, wksp_part_max, wksp_data_max ) ); FD_TEST( wksp );
  FD_TEST( !fd_shmem_join_anonymous( "wksp", FD_SHMEM_JOIN_MODE_READ_WRITE, wksp, wksp_mem, FD_SHMEM_NORMAL_PAGE_SZ, mem_req>>FD_SHMEM_NORMAL_LG_PAGE_SZ ) );

  static uchar metrics_scratch[ FD_METRICS_FOOTPRINT( 0UL ) ] __attribute__((aligned(FD_METRICS_ALIGN)));
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) ); /* leader paths run metrics_write */

  test_ag_become_leader_refuses_settled_slot( wksp ); fd_wksp_reset( wksp, 42U );
  test_ag_became_leader_names_own_parent( wksp ); fd_wksp_reset( wksp, 42U );
  test_ag_produced_window_publishes_nothing( wksp ); fd_wksp_reset( wksp, 42U );
  test_ag_init_parent_ready_names_root( wksp );

  FD_TEST( mock_store_view_success_cnt==mock_store_view_release_cnt );

  FD_TEST( !fd_shmem_leave_anonymous( wksp, NULL ) );
  fd_wksp_delete( fd_wksp_leave( wksp ) );
  free( wksp_mem );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
