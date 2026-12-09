/* test_replay_snapshot covers replay's side of a snapshot in
   production (snapmk_done and snapshot_due_for_root) on a heap workspace at small capacities:
   no gigantic pages and nothing locked past the 8 MiB the Hexis CI
   gives (CLAUDE.md, Tests).  The rest of the tile is test_replay_tile's. */

#define _GNU_SOURCE
#include "fd_replay_tile.c"
#include "../../flamenco/accdb/fd_accdb_private.h"

#include <stdlib.h>
#include <sys/mman.h>
#include <unistd.h>

/* an accdb join whose sync word the tests set (fd_accdb_snapshot_idle) */

static fd_accdb_shmem_t * g_shmem;
static fd_accdb_t *       g_accdb;
static void *             g_shmem_mem;
static int                g_fd;

static void
accdb_new( void ) {
  ulong fp = fd_accdb_shmem_footprint( 64UL, 8UL, 4UL, 4UL, 32UL<<20, 2UL, 1UL, 0UL );
  g_shmem_mem = aligned_alloc( fd_accdb_shmem_align(), fp );
  g_shmem = fd_accdb_shmem_join( fd_accdb_shmem_new( g_shmem_mem, 64UL, 8UL, 4UL, 4UL, 1UL<<30, 32UL<<20, 2UL, 0, 42UL, 1UL, 0UL ) );
  FD_TEST( g_shmem );
  g_fd = memfd_create( "test_replay_snapshot", 0 );
  FD_TEST( g_fd>=0 );
  void * jmem = aligned_alloc( fd_accdb_align(), fd_accdb_footprint( 8UL, 0 ) );
  g_accdb = fd_accdb_join( fd_accdb_new( jmem, g_shmem, g_fd, 0UL, NULL, NULL, 0UL, 0 ) );
  FD_TEST( g_accdb );
}

/* A failed full drops the base of later incrementals and retries the
   full after retry_blocks blocks, doubled per failure in a row up to
   the full interval; a success clears the streak. */

static void
test_snapmk_failed_full_retry( fd_wksp_t * wksp ) {
  static fd_replay_tile_t ctx[ 1 ];
  fd_memset( ctx, 0, sizeof(fd_replay_tile_t) );
  ulong const bank_cnt = 4UL;
  void * banks_mem = fd_wksp_alloc_laddr( wksp, fd_banks_align(), fd_banks_footprint( bank_cnt, 8UL, 8UL, 8UL ), 1UL );
  FD_TEST( banks_mem );
  ctx->banks = fd_banks_join( fd_banks_new( banks_mem, FD_STAKE_DELEGATIONS_FD, bank_cnt, 8UL, 8UL, 128UL, 8UL, 0, 43UL ) );
  FD_TEST( ctx->banks );
  fd_bank_t * root = fd_banks_init_bank( ctx->banks );
  FD_TEST( root );
  root->f.slot         = 700UL;
  root->f.block_height = 50000UL;
  ctx->snapmk.bank_idx             = root->idx;
  ctx->snapmk.base_slot            = 500UL;
  ctx->snapmk.full_interval_blocks = 5000UL;
  ctx->snapmk.retry_blocks         = 1000UL;
  ctx->accdb                       = g_accdb;

  ulong const want[ 4 ] = { 1000UL, 2000UL, 4000UL, 5000UL };
  for( ulong i=0UL; i<4UL; i++ ) {
    root->refcnt++;
    FD_TEST( fd_epoch_credits_view_init( ctx->snapmk.epoch_credits_view, fd_bank_epoch_credits( root ), root->epoch_credits_fork_id ) );
    ctx->snapmk.active      = 1;
    ctx->snapmk.incremental = 0;
    snapmk_done( ctx, NULL, 0 );
    FD_TEST( ctx->snapmk.base_slot==ULONG_MAX );
    FD_TEST( ctx->snapmk.fail_streak==i+1UL );
    FD_TEST( ctx->snapmk.next_full_block_height==50000UL+want[ i ] );
    FD_TEST( ctx->metrics.snapshot_failed[ FD_METRICS_ENUM_SNAP_TYPE_V_FULL_IDX ]==i+1UL );
  }

  /* no incremental is due without a base */
  ctx->caught_up                             = 1;
  ctx->snapmk.supported                      = 1;
  ctx->snapmk.scheduled_at_slot              = ULONG_MAX;
  ctx->snapmk.incremental_interval_blocks    = 100UL;
  ctx->snapmk.next_incremental_block_height  = 50100UL;
  int incremental = -1;
  FD_TEST( !snapshot_due_for_root( ctx, 50100UL, 800UL, 50200UL, 50200UL, &incremental ) );

  root->refcnt++;
  FD_TEST( fd_epoch_credits_view_init( ctx->snapmk.epoch_credits_view, fd_bank_epoch_credits( root ), root->epoch_credits_fork_id ) );
  ctx->snapmk.active = 1;
  snapmk_done( ctx, NULL, 1 );
  FD_TEST( ctx->snapmk.base_slot==700UL && !ctx->snapmk.fail_streak );
  FD_LOG_NOTICE(( "pass: test_snapmk_failed_full_retry" ));
}

/* No snapshot starts while the accdb is not IDLE (a sweep of the last
   one's keeps, or an abort not yet acknowledged). */

static void
test_snapshot_waits_accdb_idle( void ) {
  static fd_replay_tile_t ctx[ 1 ];
  fd_memset( ctx, 0, sizeof(fd_replay_tile_t) );
  ctx->accdb = g_accdb;
  fd_accdb_shmem_t * shmem = g_shmem;

  ctx->caught_up                     = 1;
  ctx->snapmk.supported              = 1;
  ctx->snapmk.scheduled_at_slot      = ULONG_MAX;
  ctx->snapmk.full_interval_blocks   = 100UL;
  ctx->snapmk.next_full_block_height = 100UL;
  ctx->snapmk.base_slot              = ULONG_MAX;
  int incremental = -1;
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_DONE;
  FD_TEST( !snapshot_due_for_root( ctx, 99UL, 300UL, 100UL, 100UL, &incremental ) );
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_WORD( FD_ACCDB_SNAPSHOT_SYNC_ABORT, FD_ACCDB_SNAP_FAIL_KEEP_BYTES );
  FD_TEST( !snapshot_due_for_root( ctx, 99UL, 300UL, 100UL, 100UL, &incremental ) );
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_IDLE;
  FD_TEST( snapshot_due_for_root( ctx, 99UL, 300UL, 100UL, 100UL, &incremental ) );
  FD_LOG_NOTICE(( "pass: test_snapshot_waits_accdb_idle" ));
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  ulong const mem_req       = 64UL<<20;
  ulong       wksp_part_max = fd_wksp_part_max_est( mem_req, 1UL<<20 );
  ulong       wksp_data_max = fd_wksp_data_max_est( mem_req, wksp_part_max );
  void *      wksp_mem      = aligned_alloc( FD_SHMEM_NORMAL_PAGE_SZ, mem_req ); FD_TEST( wksp_mem );
  fd_wksp_t * wksp          = fd_wksp_new( wksp_mem, "replay_snap", 1U, wksp_part_max, wksp_data_max ); FD_TEST( wksp );
  fd_shmem_join_anonymous( "replay_snap", FD_SHMEM_JOIN_MODE_READ_WRITE, wksp, wksp_mem, FD_SHMEM_NORMAL_PAGE_SZ, mem_req>>FD_SHMEM_NORMAL_LG_PAGE_SZ );
  accdb_new();

  test_snapmk_failed_full_retry( wksp );  fd_wksp_reset( wksp, 42U );
  test_snapshot_waits_accdb_idle();

  free( g_accdb ); free( g_shmem_mem ); close( g_fd );
  fd_shmem_leave_anonymous( wksp, NULL );
  fd_wksp_delete( wksp );
  free( wksp_mem );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
