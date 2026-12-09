/* test_accdb_keeps_racesan.c weaves readers and the snapshot producer
   against the accdb tile while it keeps a snapshot's versions
   (fd_accdb.c "Snapshot keeps"), at the racesan hooks in fd_accdb.c.

   Each test runs fibers to completion in random schedules (seeded,
   --seed-base N), with the value each reader returns as the oracle.
   The accdb is small (4096 accounts, 16 writes per slot, a tiny cache)
   so the binary stays well below 1 GiB. */

#define _GNU_SOURCE

#include "fd_accdb.h"
#include "fd_accdb_cache.h"
#include "fd_accdb_private.h"
#include "../../util/fd_util.h"
#include "../../util/racesan/fd_racesan_async.h"
#include "../../util/racesan/fd_racesan_weave.h"
#include "../../util/racesan/fd_racesan_target.h"

#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/mman.h>

#define SENTINEL ((fd_accdb_fork_id_t){ .val = USHORT_MAX })

#define ITER            (512UL)
#define STEP_MAX        (100000UL)
#define FIBER_STACK_MAX (1UL<<21)

#define T_MAX_ACCOUNTS    (4096UL)
#define T_MAX_LIVE_SLOTS  (64UL)
#define T_WRITES_PER_SLOT (16UL)
#define T_PARTITION_CNT   (64UL)
#define T_PARTITION_SZ    (1UL<<30)
#define T_JOINER_CNT      (8UL)
#define T_CACHE_RESERVED  (8UL)

static void *             g_shmem_mem;
static fd_accdb_shmem_t * g_shmem;
static int                g_fd;
static ulong              g_seed_base;

static uint g_keep_log[ ITER+8UL ];

static ulong
tiny_cache_footprint( void ) {
  ulong const data[ FD_ACCDB_CACHE_CLASS_CNT ] =
    { 128UL, 512UL, 2048UL, 8192UL, 32768UL, 131072UL, 1048576UL, 10485760UL };
  ulong sum = 0UL;
  for( ulong c=0UL; c<FD_ACCDB_CACHE_CLASS_CNT; c++ ) sum += data[ c ] + FD_ACCDB_CACHE_META_SZ;
  return T_CACHE_RESERVED*sum;
}

static void
shmem_new( void ) {
  g_fd = memfd_create( "accdb_keeps_racesan", 0 );
  FD_TEST( g_fd>=0 );
  ulong fp = fd_accdb_shmem_footprint( T_MAX_ACCOUNTS, T_MAX_LIVE_SLOTS, T_WRITES_PER_SLOT, T_PARTITION_CNT, tiny_cache_footprint(), T_CACHE_RESERVED, T_JOINER_CNT, 0UL );
  FD_TEST( fp );
  g_shmem_mem = aligned_alloc( fd_accdb_shmem_align(), fp );
  FD_TEST( g_shmem_mem );
  g_shmem = fd_accdb_shmem_join( fd_accdb_shmem_new( g_shmem_mem, T_MAX_ACCOUNTS, T_MAX_LIVE_SLOTS, T_WRITES_PER_SLOT, T_PARTITION_CNT,
                                                     T_PARTITION_SZ, tiny_cache_footprint(), T_CACHE_RESERVED, 0, 42UL, T_JOINER_CNT, 0UL ) );
  FD_TEST( g_shmem );
}

static void
shmem_delete( void ) {
  free( g_shmem_mem );
  close( g_fd );
}

static fd_accdb_t *
join_new( void ) {
  void * mem = aligned_alloc( fd_accdb_align(), fd_accdb_footprint( T_MAX_LIVE_SLOTS, 1 ) );
  FD_TEST( mem );
  fd_accdb_t * accdb = fd_accdb_join( fd_accdb_new( mem, g_shmem, g_fd, 0UL, NULL, NULL, 0UL, 1 ) );
  FD_TEST( accdb );
  fd_accdb_set_preevict_interval( accdb, 0L );
  return accdb;
}

static ulong *
sync_word( void ) {
  return &g_shmem->snapshot_sync;
}

static void
key_of( uchar key[ 32 ],
        ulong i ) {
  memset( key, 0, 32UL );
  key[ 0 ] = 0xC3;
  FD_STORE( ulong, key+1, i );
}

static uchar g_owner[ 32 ] = { 9 };

static void
write_one( fd_accdb_t *       accdb,
           fd_accdb_fork_id_t fork_id,
           uchar const *      pubkey,
           ulong              lamports ) {
  uchar const * pks[ 1 ] = { pubkey };
  int wr[ 1 ] = { 1 };
  fd_acc_t acc[ 1 ];
  memset( acc, 0, sizeof(acc) );
  fd_accdb_acquire( accdb, fork_id, 1UL, pks, wr, acc );
  acc[ 0 ].lamports = lamports;
  acc[ 0 ].data_len = 0UL;
  memcpy( acc[ 0 ].owner, g_owner, 32UL );
  acc[ 0 ].commit = 1;
  fd_accdb_release( accdb, 1UL, acc );
}

static void
drain( fd_accdb_t * accdb ) {
  int busy = 0;
  fd_accdb_background( accdb, &busy );
}

/* trunk builds the root and roots n accounts (lamports 10+i) on it,
   then starts a full snapshot, with bg as the accdb tile.  Returns the
   root. */

static fd_accdb_fork_id_t
trunk( fd_accdb_t * ctl,
       fd_accdb_t * bg,
       ulong        n ) {
  fd_accdb_fork_id_t root = fd_accdb_attach_child( ctl, SENTINEL );
  fd_accdb_fork_id_t f    = fd_accdb_attach_child( ctl, root );
  uchar key[ 32 ];
  for( ulong i=0UL; i<n; i++ ) { key_of( key, i ); write_one( ctl, f, key, 10UL+i ); }
  fd_accdb_advance_root( ctl, f );
  drain( bg );
  fd_accdb_snapshot_sync_advance( sync_word(), FD_ACCDB_SNAPSHOT_SYNC_START_FULL );
  drain( bg );
  FD_TEST( fd_accdb_snapshot_sync_state( sync_word() )==FD_ACCDB_SNAPSHOT_SYNC_RUNNING );
  return f;
}

/* fibers */

struct fiber {
  fd_racesan_async_t async[ 1 ];
  fd_accdb_t *       accdb;
  uchar              stack[ FIBER_STACK_MAX ] __attribute__((aligned(4096)));
  fd_accdb_fork_id_t fork_id;
  uchar              key[ 32 ];
  ulong              lamports;
  int                rc;
  uint               gen;
  int                won;
};
typedef struct fiber fiber_t;

static fiber_t g_fiber[ 3 ];

static void
fiber_background_exec( void * _f ) {
  fiber_t * f = _f;
  drain( f->accdb );
}

/* rootread reads key at the root until it reads it at the new root
   (generation new_gen), where the account is closed; at the old root
   it holds old_lamports. */

static ulong g_old_seen;
static ulong g_new_seen;

static void
fiber_rootread_exec( void * _f ) {
  fiber_t * f = _f;
  uint  new_gen      = f->gen;
  ulong old_lamports = f->lamports;
  for(;;) {
    uchar owner[ 32 ];
    int   exec;
    ulong data_len, lamports;
    uint  gen;
    int rc = fd_accdb_read_one_root( f->accdb, f->key, &lamports, &exec, owner, NULL, &data_len, &gen );
    if( rc!=FD_ACCDB_READ_ONE_ROOT_BUSY ) {
      if( gen==new_gen ) {
        FD_TEST( rc==FD_ACCDB_READ_ONE_NOCACHE_MISS );
        g_new_seen++;
        break;
      }
      FD_TEST( rc!=FD_ACCDB_READ_ONE_NOCACHE_MISS && lamports==old_lamports );
      g_old_seen++;
    }
    fd_racesan_hook( "keeps_test:reread" );
  }
}

static void
fiber_acquire_exec( void * _f ) {
  fiber_t * f = _f;
  uchar const * pks[ 1 ] = { f->key };
  int wr[ 1 ] = { 0 };
  fd_acc_t acc[ 1 ];
  memset( acc, 0, sizeof(acc) );
  fd_accdb_acquire( f->accdb, f->fork_id, 1UL, pks, wr, acc );
  f->lamports = acc[ 0 ].lamports;
  fd_accdb_release( f->accdb, 1UL, acc );
}

/* replay's advance_root, published while the others run, and an
   accdb tile that applies it once published */

static int g_published;

static void
fiber_publish_exec( void * _f ) {
  fiber_t * f = _f;
  fd_racesan_hook( "keeps_test:pre_publish" );
  fd_accdb_advance_root( f->accdb, f->fork_id );
  FD_VOLATILE( g_published ) = 1;
}

static void
fiber_apply_exec( void * _f ) {
  fiber_t * f = _f;
  while( !FD_VOLATILE_CONST( g_published ) || fd_accdb_requests_pending( f->accdb ) ) {
    drain( f->accdb );
    fd_racesan_hook( "keeps_test:apply" );
  }
}

/* snapmk's commit: one CAS from RUNNING to DONE */

static void
fiber_commit_exec( void * _f ) {
  fiber_t * f = _f;
  fd_racesan_hook( "keeps_test:pre_commit" );
  f->won = fd_accdb_snapshot_sync_cas( sync_word(), FD_ACCDB_SNAPSHOT_SYNC_RUNNING, FD_ACCDB_SNAPSHOT_SYNC_DONE );
}

static fd_racesan_async_t *
fiber_new( fiber_t *               f,
           fd_accdb_t *            accdb,
           fd_racesan_async_fn_t * fn ) {
  f->accdb    = accdb;
  f->lamports = ULONG_MAX;
  f->rc       = INT_MAX;
  f->won      = -1;
  fd_racesan_async_new( f->async, f->stack, FIBER_STACK_MAX, fn, f );
  return f->async;
}

static void
weave3( fd_racesan_async_t * a,
        fd_racesan_async_t * b,
        fd_racesan_async_t * c,
        ulong                iter ) {
  fd_racesan_weave_t w[ 1 ];
  fd_racesan_weave_new( w );
  fd_racesan_weave_add( w, a );
  fd_racesan_weave_add( w, b );
  fd_racesan_weave_add( w, c );
  fd_racesan_weave_exec_rand( w, fd_ulong_hash( iter ^ g_seed_base ), STEP_MAX );
  FD_TEST( !w->rem_cnt );
  fd_racesan_weave_delete( w );
  fd_racesan_async_delete( a );
  fd_racesan_async_delete( b );
  fd_racesan_async_delete( c );
}

static void
weave2( fd_racesan_async_t * a,
        fd_racesan_async_t * b,
        ulong                iter ) {
  fd_racesan_weave_t w[ 1 ];
  fd_racesan_weave_new( w );
  fd_racesan_weave_add( w, a );
  fd_racesan_weave_add( w, b );
  fd_racesan_weave_exec_rand( w, fd_ulong_hash( iter ^ g_seed_base ), STEP_MAX );
  FD_TEST( !w->rem_cnt );
  fd_racesan_weave_delete( w );
  fd_racesan_async_delete( a );
  fd_racesan_async_delete( b );
}

/* race_rootread_vs_keep: a read at the root against the root pass that
   closes the account while the snapshot keeps its version.  The read
   may return BUSY, the old value at the old root, or the account
   closed at the new root; never the kept value at the new root. */

static void
race_rootread_vs_keep( void ) {
  shmem_new();
  fd_accdb_t * ctl = join_new();
  fd_accdb_t * jr  = join_new();
  fd_accdb_t * jb  = join_new();
  fd_accdb_snapshot_keep_init( jb, g_keep_log, ITER, 1UL<<30 );
  fd_accdb_fork_id_t root = trunk( ctl, jb, ITER );
  g_old_seen = g_new_seen = 0UL;
  FD_TEST( g_shmem->snap_gen!=UINT_MAX );
  for( ulong i=0UL; i<ITER; i++ ) {
    fd_accdb_fork_id_t a     = fd_accdb_attach_child( ctl, root );
    uint               a_gen = g_shmem->generation-1U;
    fiber_t * r = &g_fiber[ 0 ];
    key_of( r->key, i );
    write_one( ctl, a, r->key, 0UL );
    g_published = 0;
    g_fiber[ 2 ].fork_id = a;
    fd_racesan_async_t * ra = fiber_new( r, jr, fiber_rootread_exec );
    r->gen      = a_gen;
    r->lamports = 10UL+i;
    weave3( ra, fiber_new( &g_fiber[ 1 ], jb, fiber_apply_exec ), fiber_new( &g_fiber[ 2 ], ctl, fiber_publish_exec ), i );
    while( fd_accdb_requests_pending( ctl ) ) drain( jb );
    root = a;
  }
  FD_LOG_NOTICE(( "race_rootread_vs_keep: %lu old root reads, %lu new root reads", g_old_seen, g_new_seen ));
  FD_TEST( g_old_seen && g_new_seen==ITER );
  FD_TEST( fd_accdb_metrics( jb )->snapshot_keep_live==ITER );
  free( ctl ); free( jr ); free( jb );
  shmem_delete();
}

/* snap_cycle_start roots key with lamports on a new child of *root,
   then starts a full snapshot with bg as the accdb tile. */

static void
snap_cycle_start( fd_accdb_t *         ctl,
                  fd_accdb_t *         bg,
                  fd_accdb_fork_id_t * root,
                  uchar const *        key,
                  ulong                key_cnt,
                  ulong                lamports ) {
  fd_accdb_fork_id_t f = fd_accdb_attach_child( ctl, *root );
  for( ulong k=0UL; k<key_cnt; k++ ) write_one( ctl, f, key+32UL*k, lamports+k );
  fd_accdb_advance_root( ctl, f );
  while( fd_accdb_requests_pending( ctl ) ) drain( bg );
  *root = f;
  FD_TEST( fd_accdb_snapshot_idle( bg ) );
  fd_accdb_snapshot_sync_advance( sync_word(), FD_ACCDB_SNAPSHOT_SYNC_START_FULL );
  drain( bg );
  FD_TEST( fd_accdb_snapshot_sync_state( sync_word() )==FD_ACCDB_SNAPSHOT_SYNC_RUNNING );
}

/* race_acquire_vs_sweep: an acquire on a live fork against the sweep of
   a closed account's keep (the keep, then its shadow tombstone).  The
   account is closed at the root, so the acquire never sees the kept
   value.  One snapshot per iteration. */

static void
race_acquire_vs_sweep( void ) {
  shmem_new();
  fd_accdb_t * ctl = join_new();
  fd_accdb_t * jr  = join_new();
  fd_accdb_t * jb  = join_new();
  fd_accdb_snapshot_keep_init( jb, g_keep_log, ITER, 1UL<<30 );
  fd_accdb_fork_id_t root = fd_accdb_attach_child( ctl, SENTINEL );
  for( ulong i=0UL; i<ITER; i++ ) {
    fiber_t * r = &g_fiber[ 0 ];
    key_of( r->key, i );
    snap_cycle_start( ctl, jb, &root, r->key, 1UL, 10UL );
    fd_accdb_fork_id_t a = fd_accdb_attach_child( ctl, root );
    write_one( ctl, a, r->key, 0UL );
    fd_accdb_advance_root( ctl, a );
    while( fd_accdb_requests_pending( ctl ) ) drain( jb );
    root = a;
    FD_TEST( fd_accdb_metrics( jb )->snapshot_keep_live==1UL );
    FD_TEST( fd_accdb_snapshot_sync_cas( sync_word(), FD_ACCDB_SNAPSHOT_SYNC_RUNNING, FD_ACCDB_SNAPSHOT_SYNC_DONE ) );
    r->fork_id = fd_accdb_attach_child( ctl, root );
    weave2( fiber_new( r, jr, fiber_acquire_exec ), fiber_new( &g_fiber[ 1 ], jb, fiber_background_exec ), i );
    FD_TEST( !r->lamports );
    while( !fd_accdb_snapshot_idle( jb ) ) drain( jb );
    FD_TEST( !fd_accdb_shmetrics( jb )->accounts_total );
    fd_accdb_purge( ctl, r->fork_id );
    while( fd_accdb_requests_pending( ctl ) ) drain( jb );
  }
  FD_TEST( fd_accdb_metrics( jb )->snapshot_keep_total==ITER );
  free( ctl ); free( jr ); free( jb );
  shmem_delete();
}

/* race_keep_vs_purge: rooting one branch keeps the snapshot's version
   while its sibling, with another version of the account, is purged in
   the same pass, against a reader on the winner's child. */

static void
race_keep_vs_purge( void ) {
  shmem_new();
  fd_accdb_t * ctl = join_new();
  fd_accdb_t * jr  = join_new();
  fd_accdb_t * jb  = join_new();
  fd_accdb_snapshot_keep_init( jb, g_keep_log, ITER, 1UL<<30 );
  fd_accdb_fork_id_t root = trunk( ctl, jb, ITER );
  for( ulong i=0UL; i<ITER; i++ ) {
    fiber_t * r = &g_fiber[ 0 ];
    key_of( r->key, i );
    fd_accdb_fork_id_t a = fd_accdb_attach_child( ctl, root );
    fd_accdb_fork_id_t b = fd_accdb_attach_child( ctl, root );
    write_one( ctl, b, r->key, 30UL );
    write_one( ctl, a, r->key, 20UL );
    fd_accdb_fork_id_t a1 = fd_accdb_attach_child( ctl, a );
    fd_accdb_advance_root( ctl, a );
    r->fork_id = a1;
    weave2( fiber_new( r, jr, fiber_acquire_exec ), fiber_new( &g_fiber[ 1 ], jb, fiber_background_exec ), i );
    FD_TEST( r->lamports==20UL );
    while( fd_accdb_requests_pending( ctl ) ) drain( jb );
    fd_accdb_advance_root( ctl, a1 );
    while( fd_accdb_requests_pending( ctl ) ) drain( jb );
    root = a1;
    FD_TEST( fd_accdb_shmetrics( jb )->accounts_total==ITER+i+1UL );
  }
  FD_TEST( fd_accdb_metrics( jb )->snapshot_keep_total==ITER );
  FD_TEST( !fd_accdb_metrics( jb )->snapshot_keep_unexpected );
  FD_TEST( fd_accdb_snapshot_sync_cas( sync_word(), FD_ACCDB_SNAPSHOT_SYNC_RUNNING, FD_ACCDB_SNAPSHOT_SYNC_DONE ) );
  while( !fd_accdb_snapshot_idle( jb ) ) drain( jb );
  FD_TEST( fd_accdb_shmetrics( jb )->accounts_total==ITER );
  free( ctl ); free( jr ); free( jb );
  shmem_delete();
}

/* race_commit_vs_abort: snapmk's commit CAS against the accdb tile
   aborting at a keep past the budget (one keep allowed, two roots).
   Exactly one wins.  When the commit wins, the keep the snapshot read
   is still linked when it commits, and the word stays DONE. */

static void
race_commit_vs_abort( void ) {
  shmem_new();
  fd_accdb_t * ctl = join_new();
  fd_accdb_t * jb  = join_new();
  fd_accdb_snapshot_keep_init( jb, g_keep_log, 1UL, 1UL<<30 );
  fd_accdb_fork_id_t root = fd_accdb_attach_child( ctl, SENTINEL );
  uchar key[ 2 ][ 32 ];
  key_of( key[ 0 ], 0UL );
  key_of( key[ 1 ], 1UL );
  ulong commits = 0UL, aborts = 0UL;
  for( ulong i=0UL; i<ITER; i++ ) {
    snap_cycle_start( ctl, jb, &root, key[ 0 ], 2UL, 10UL );
    fd_accdb_fork_id_t a = fd_accdb_attach_child( ctl, root );
    write_one( ctl, a, key[ 0 ], 20UL );
    write_one( ctl, a, key[ 1 ], 21UL );
    fd_accdb_advance_root( ctl, a );
    root = a;
    fiber_t * c = &g_fiber[ 0 ];
    ulong refused0 = fd_accdb_metrics( jb )->snapshot_keep_refused[ FD_ACCDB_SNAP_FAIL_KEEP_ACCOUNTS ];
    weave2( fiber_new( c, ctl, fiber_commit_exec ), fiber_new( &g_fiber[ 1 ], jb, fiber_background_exec ), i );
    ulong state   = fd_accdb_snapshot_sync_state ( sync_word() );
    ulong reason  = fd_accdb_snapshot_sync_reason( sync_word() );
    ulong refused = fd_accdb_metrics( jb )->snapshot_keep_refused[ FD_ACCDB_SNAP_FAIL_KEEP_ACCOUNTS ]-refused0;
    if( c->won ) {
      FD_TEST( state==FD_ACCDB_SNAPSHOT_SYNC_DONE && !refused );
      commits++;
    } else {
      FD_TEST( state==FD_ACCDB_SNAPSHOT_SYNC_ABORT && reason==FD_ACCDB_SNAP_FAIL_KEEP_ACCOUNTS && refused==1UL );
      FD_TEST( fd_accdb_snapshot_sync_cas( sync_word(), FD_ACCDB_SNAPSHOT_SYNC_WORD( FD_ACCDB_SNAPSHOT_SYNC_ABORT, reason ),
                                           FD_ACCDB_SNAPSHOT_SYNC_WORD( FD_ACCDB_SNAPSHOT_SYNC_ABORT_ACK, reason ) ) );
      aborts++;
    }
    while( fd_accdb_requests_pending( ctl ) ) drain( jb );
    while( !fd_accdb_snapshot_idle( jb ) ) drain( jb );
    FD_TEST( fd_accdb_shmetrics( jb )->accounts_total==2UL );
  }
  FD_LOG_NOTICE(( "race_commit_vs_abort: %lu commits, %lu aborts", commits, aborts ));
  FD_TEST( commits && aborts );
  free( ctl ); free( jb );
  shmem_delete();
}

struct test_case { char const * name; void (*fn)( void ); };

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  g_seed_base = fd_env_strip_cmdline_ulong( &argc, &argv, "--seed-base", NULL, 0UL );

# define TEST( name ) { #name, name }
  struct test_case cases[] = {
    TEST( race_rootread_vs_keep ),
    TEST( race_acquire_vs_sweep ),
    TEST( race_keep_vs_purge ),
    TEST( race_commit_vs_abort ),
    {0}
  };
# undef TEST

  for( struct test_case * tc=cases; tc->name; tc++ ) {
    int run = argc<=1;
    for( int a=1; a<argc; a++ ) if( !strcmp( argv[ a ], tc->name ) ) run = 1;
    if( !run ) continue;
    FD_LOG_NOTICE(( "Running %s", tc->name ));
    tc->fn();
  }

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
