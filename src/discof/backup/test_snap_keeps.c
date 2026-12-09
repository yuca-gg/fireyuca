/* test_snap_keeps produces full and incremental snapshots of a small
   real accdb while the root keeps advancing, with a producer built from
   the functions the snapshot tiles use (fd_backup_cache_scan and _read
   for the cache, fd_snapmk_accparse_lookup on records read back from
   the file for the disk, fd_accdb_read_one_snap on the delta for an
   incremental), and checks each against an oracle of the accounts at
   the snapshot's slot.  A seeded schedule interleaves, between producer
   steps: writes, closes and reopens rooted on new forks, unrooted
   writes that are purged, accdb tile calls (roots, sweeps, compaction,
   pre-eviction) and cache eviction (the cache has a few lines per
   class).  Per snapshot it checks that the set produced is the
   oracle's (nothing missing, nothing twice, nothing from a later
   slot), loads it into a second accdb and compares account by account,
   and applies each incremental over its full there.

   It exercises the functions, not the tiles: a sequencing error inside
   snapmk is test_snapmk_tile's.  The snapshot is held for compaction
   (snap_hold ALL) from the start to the end, unless the schedule
   releases partitions the way snapmk does after the capture.

   --seed-cnt N (default 1000) seeds from --seed0. */

#define _GNU_SOURCE
#include "fd_backup_cache.h"
#include "fd_backup_disk.h"
#include "../../flamenco/accdb/fd_accdb.h"
#include "../../flamenco/accdb/fd_accdb_private.h"
#include "../../util/fd_util.h"

#include <stdlib.h>
#include <unistd.h>
#include <sys/mman.h>

#define SENTINEL ((fd_accdb_fork_id_t){ .val = USHORT_MAX })

#define KEY_CNT      (48UL)
#define DATA_MAX     (512UL<<10)
#define MAX_ACCOUNTS (4096UL)
#define LIVE_SLOTS   (16UL)
#define WPS          (16UL)
#define PART_CNT     (64UL)
#define PART_SZ      (11UL<<20)
#define CACHE_RES    (2UL)
#define DELTA_MAX    (1024UL)

/* an account's state: data is data_len bytes of fill */

struct acct {
  ulong lamports;
  uchar owner;
  uchar fill;
  ulong data_len;
};
typedef struct acct acct_t;

static uchar    g_key[ KEY_CNT ][ 32 ];
static acct_t   g_model[ KEY_CNT ];      /* state at the root */
static fd_rng_t g_rng[ 1 ];
static uint     g_keep_log[ 8192 ];

static ulong
cache_fp( void ) {
  ulong const data[ FD_ACCDB_CACHE_CLASS_CNT ] =
    { 128UL, 512UL, 2048UL, 8192UL, 32768UL, 131072UL, 1048576UL, 10485760UL };
  ulong sum = 0UL;
  for( ulong c=0UL; c<FD_ACCDB_CACHE_CLASS_CNT; c++ ) sum += data[ c ] + FD_ACCDB_CACHE_META_SZ;
  return CACHE_RES*sum;
}

struct db {
  void *             shmem_mem;
  fd_accdb_shmem_t * shmem;
  fd_accdb_t *       accdb;
  int                fd;
  fd_accdb_fork_id_t root;
};
typedef struct db db_t;

static void
db_new( db_t * db ) {
  db->fd = memfd_create( "test_snap_keeps", 0 );
  FD_TEST( db->fd>=0 );
  ulong fp = fd_accdb_shmem_footprint( MAX_ACCOUNTS, LIVE_SLOTS, WPS, PART_CNT, cache_fp(), CACHE_RES, 2UL, DELTA_MAX );
  FD_TEST( fp );
  db->shmem_mem = aligned_alloc( fd_accdb_shmem_align(), fp );
  db->shmem = fd_accdb_shmem_join( fd_accdb_shmem_new( db->shmem_mem, MAX_ACCOUNTS, LIVE_SLOTS, WPS, PART_CNT, PART_SZ,
                                                       cache_fp(), CACHE_RES, 0, 42UL, 2UL, DELTA_MAX ) );
  FD_TEST( db->shmem );
  void * mem = aligned_alloc( fd_accdb_align(), fd_accdb_footprint( LIVE_SLOTS, 1 ) );
  db->accdb = fd_accdb_join( fd_accdb_new( mem, db->shmem, db->fd, 0UL, NULL, NULL, 0UL, 1 ) );
  FD_TEST( db->accdb );
  fd_accdb_set_preevict_interval( db->accdb, 0L );
  fd_accdb_snapshot_keep_init( db->accdb, g_keep_log, 8192UL, 1UL<<30 );
  db->root = fd_accdb_attach_child( db->accdb, SENTINEL );
}

static void
db_delete( db_t * db ) {
  free( db->accdb );
  free( db->shmem_mem );
  close( db->fd );
}

static void
bg( db_t * db ) {
  int busy = 0;
  fd_accdb_background( db->accdb, &busy );
}

static void
settle( db_t * db ) {
  while( fd_accdb_requests_pending( db->accdb ) ) bg( db );
}

static uchar g_buf[ PART_SZ ];

static void
write_acct( fd_accdb_t *       accdb,
            fd_accdb_fork_id_t fork,
            uchar const *      key,
            acct_t const *     a ) {
  uchar const * pks[ 1 ] = { key };
  int wr[ 1 ] = { 1 };
  fd_acc_t acc[ 1 ];
  memset( acc, 0, sizeof(acc) );
  fd_accdb_acquire( accdb, fork, 1UL, pks, wr, acc );
  acc[ 0 ].lamports = a->lamports;
  acc[ 0 ].data_len = a->data_len;
  memset( acc[ 0 ].owner, a->owner, 32UL );
  if( a->data_len ) memset( acc[ 0 ].data, a->fill, a->data_len );
  acc[ 0 ].commit = 1;
  fd_accdb_release( accdb, 1UL, acc );
}

static void
rand_acct( acct_t * a ) {
  a->lamports = fd_rng_uint_roll( g_rng, 6U ) ? 1UL+fd_rng_ulong_roll( g_rng, 1000000UL ) : 0UL;
  a->owner    = (uchar)( 1U+fd_rng_uint_roll( g_rng, 200U ) );
  a->fill     = (uchar)fd_rng_uint( g_rng );
  /* mostly small, a third up to 512 KiB: enough bytes to fill
     partitions, free a third of them and get them compacted */
  ulong max   = fd_rng_uint_roll( g_rng, 3U ) ? 300UL : DATA_MAX;
  a->data_len = a->lamports ? fd_rng_ulong_roll( g_rng, max+1UL ) : 0UL;
}

/* op does one random step of the workload: rooted writes (or closes),
   unrooted writes purged, or accdb tile calls. */

static void
op( db_t * db ) {
  uint r = fd_rng_uint_roll( g_rng, 10U );
  if( r<5U ) {
    fd_accdb_fork_id_t f = fd_accdb_attach_child( db->accdb, db->root );
    ulong n = 1UL+fd_rng_ulong_roll( g_rng, 6UL );
    for( ulong i=0UL; i<n; i++ ) {
      ulong k = fd_rng_ulong_roll( g_rng, KEY_CNT );
      acct_t a; rand_acct( &a );
      write_acct( db->accdb, f, g_key[ k ], &a );
      g_model[ k ] = a;
    }
    if( fd_rng_uint_roll( g_rng, 3U ) ) {
      /* a losing sibling */
      fd_accdb_fork_id_t s = fd_accdb_attach_child( db->accdb, db->root );
      acct_t a; rand_acct( &a );
      write_acct( db->accdb, s, g_key[ fd_rng_ulong_roll( g_rng, KEY_CNT ) ], &a );
    }
    fd_accdb_advance_root( db->accdb, f );
    db->root = f;
    bg( db );
  } else if( r<6U ) {
    fd_accdb_fork_id_t f = fd_accdb_attach_child( db->accdb, db->root );
    acct_t a; rand_acct( &a );
    write_acct( db->accdb, f, g_key[ fd_rng_ulong_roll( g_rng, KEY_CNT ) ], &a );
    fd_accdb_purge( db->accdb, f );
    bg( db );
  } else {
    ulong n = 1UL+fd_rng_ulong_roll( g_rng, 4UL );
    for( ulong i=0UL; i<n; i++ ) bg( db );
  }
  settle( db );
}

/* emitted is the set a snapshot produced */

static acct_t g_out[ KEY_CNT ];
static int    g_out_seen[ KEY_CNT ];

static ulong
key_idx( uchar const * pubkey ) {
  for( ulong k=0UL; k<KEY_CNT; k++ ) if( !memcmp( g_key[ k ], pubkey, 32UL ) ) return k;
  FD_LOG_ERR(( "snapshot produced an account that never existed" ));
}

static void
emit( uchar const * pubkey,
      ulong         lamports,
      uchar const * owner,
      uchar const * data,
      ulong         data_len ) {
  ulong k = key_idx( pubkey );
  FD_TEST( !g_out_seen[ k ] );   /* nothing twice */
  g_out_seen[ k ] = 1;
  acct_t * a = &g_out[ k ];
  a->lamports = lamports;
  a->owner    = owner[ 0 ];
  for( ulong i=1UL; i<32UL; i++ ) FD_TEST( owner[ i ]==owner[ 0 ] );
  a->data_len = data_len;
  a->fill     = data_len ? data[ 0 ] : 0;
  for( ulong i=0UL; i<data_len; i++ ) FD_TEST( data[ i ]==a->fill );
}

static void
snap_start( db_t * db,
            ulong  req ) {
  FD_TEST( fd_accdb_snapshot_idle( db->accdb ) );
  fd_accdb_snapshot_sync_advance( &db->shmem->snapshot_sync, req );
  while( fd_accdb_snapshot_sync_state( &db->shmem->snapshot_sync )==req ) bg( db );
  FD_TEST( fd_accdb_snapshot_sync_state( &db->shmem->snapshot_sync )==FD_ACCDB_SNAPSHOT_SYNC_RUNNING );
  memset( g_out_seen, 0, sizeof(g_out_seen) );
}

static void
snap_commit( db_t * db ) {
  FD_TEST( fd_accdb_snapshot_sync_cas( &db->shmem->snapshot_sync, FD_ACCDB_SNAPSHOT_SYNC_RUNNING, FD_ACCDB_SNAPSHOT_SYNC_DONE ) );
}

/* full produces a full snapshot: the cache, then the partitions as they
   are once the cache is done (snaprd's capture), each record claimed by
   the index entry at its exact offset. */

static ulong g_seen_cache, g_seen_disk;

static void
full( db_t * db,
      int    release_map ) {
  ulong epoch_fseq = ULONG_MAX;
  fd_backup_cache_t cache[ 1 ];
  FD_TEST( fd_backup_cache_join( cache, db->shmem, &epoch_fseq ) );
  uint g = db->shmem->snap_gen;
  fd_backup_cache_reset( cache, g );

  void * vmem = aligned_alloc( visited_set_align(), visited_set_footprint( MAX_ACCOUNTS ) );
  visited_set_t * visited = visited_set_join( visited_set_new( vmem, MAX_ACCOUNTS ) );
  FD_TEST( visited );

  static fd_backup_cache_msg_t batch[ 1 ];
  static uchar out[ 1UL<<20 ];
  while( fd_backup_cache_scan( cache, batch ) ) {
    if( fd_rng_uint_roll( g_rng, 2U ) ) op( db ); /* the scan and the copy are separate frags */
    for( ulong i=0UL; i<FD_BACKUP_CACHE_PARA; i++ ) {
      uint a = batch->acc_idx[ i ];
      if( a==UINT_MAX || fd_backup_visited_test( visited, a ) ) continue;
      fd_backup_visited_insert( visited, a );
      FD_VOLATILE( epoch_fseq ) = db->shmem->epoch;
      ulong sz = 0UL;
      int err = fd_backup_cache_read( cache, &batch->pubkey[ i ], a, out, &sz, sizeof(out) );
      FD_VOLATILE( epoch_fseq ) = ULONG_MAX;
      if( err==FD_BACKUP_CACHE_ERR_MISS ) {
        /* torn: wait for the writeback, then the disk pass claims it */
        fd_accdb_accmeta_t const * m = &cache->idx.acc_pool[ a ];
        while( !FD_ACCDB_OFF_CLEAN( fd_accdb_acc_offset( m ) ) ) bg( db );
        fd_backup_visited_remove( visited, a );
        continue;
      }
      FD_TEST( err==FD_BACKUP_CACHE_SUCCESS );
      snap_acc_hdr_t const * hdr = (snap_acc_hdr_t const *)out;
      emit( hdr->pubkey.uc, hdr->lamports, hdr->owner.uc, out+sizeof(snap_acc_hdr_t), hdr->data_len );
      g_seen_cache++;
    }
    if( fd_rng_uint_roll( g_rng, 2U ) ) op( db );
  }

  /* capture, as snaprd: the partition bounds once the cache is done */
  ulong part_off[ PART_CNT ], part_sz[ PART_CNT ], part_idx[ PART_CNT ];
  ulong part_cnt = 0UL;
  ulong part_max = fd_accdb_shmem_partition_max( db->shmem );
  for( ulong p=0UL; p<part_max; p++ ) {
    fd_accdb_shmem_partition_info_t info[ 1 ];
    fd_accdb_shmem_partition_info( db->shmem, p, info );
    ulong sz = info->write_offset_raw;
    if( !sz || info->compaction_offset>=sz ) continue;
    FD_TEST( sz<=PART_SZ );
    part_idx[ part_cnt ] = p;
    part_off[ part_cnt ] = p*PART_SZ;
    part_sz [ part_cnt ] = sz;
    part_cnt++;
  }
  if( release_map ) {
    /* snapmk after the capture: hold only the captured partitions */
    for( ulong i=0UL; i<part_cnt; i++ ) db->shmem->snap_held[ part_idx[ i ]>>6 ] |= 1UL<<( part_idx[ i ]&63UL );
    FD_COMPILER_MFENCE();
    FD_VOLATILE( db->shmem->snap_hold ) = FD_ACCDB_SNAP_HOLD_MAP;
  }

  fd_snapmk_accparse_t parse[ 1 ];
  memset( parse, 0, sizeof(parse) );
  parse->idx         = cache->idx;
  parse->visited_set = visited;
  for( ulong i=0UL; i<part_cnt; i++ ) {
    op( db );
    FD_TEST( pread( db->fd, g_buf, part_sz[ i ], (long)part_off[ i ] )==(long)part_sz[ i ] );
    for( ulong off=0UL; off+sizeof(fd_accdb_disk_meta_t)<=part_sz[ i ]; ) {
      fd_accdb_disk_meta_t const * dm = (fd_accdb_disk_meta_t const *)( g_buf+off );
      ulong rec = sizeof(fd_accdb_disk_meta_t)+dm->size;
      FD_TEST( off+rec<=part_sz[ i ] );
      ulong chain    = fd_backup_accidx_chain( &parse->idx, dm->pubkey );
      ulong file_off = part_off[ i ]+off;
      uint  a;
      if( dm->generation<=g ) {
        fd_snapmk_accparse_lookup( parse, &chain, &file_off, &a, 1UL );
        if( a!=UINT_MAX ) {
          fd_accdb_accmeta_t const * m = &parse->idx.acc_pool[ a ];
          uchar owner[ 32 ]; memcpy( owner, dm->owner, 32UL );
          emit( dm->pubkey, m->lamports, owner, (uchar const *)( dm+1 ), dm->size );
          g_seen_disk++;
        }
      }
      off += rec;
    }
    if( release_map ) {
      /* snapmk once a partition's records are resolved */
      FD_ATOMIC_FETCH_AND_AND( &db->shmem->snap_held[ part_idx[ i ]>>6 ], ~( 1UL<<( part_idx[ i ]&63UL ) ) );
    }
  }
  free( vmem );
}

/* incremental produces an incremental snapshot: the delta entries below
   snap_delta_head, each read at the snapshot's generation (a miss is a
   tombstone). */

static void
incremental( db_t * db ) {
  uint g    = db->shmem->snap_gen;
  ulong cut = db->shmem->snap_delta_head;
  uint const *             chain = (uint const *)( (uchar const *)db->shmem + db->shmem->delta.chain_off );
  fd_accdb_delta_t const * pool  = (fd_accdb_delta_t const *)( (uchar const *)db->shmem + db->shmem->delta.ele_off );
  static uchar data[ DATA_MAX ];
  for( ulong c=0UL; c<db->shmem->delta.chain_cnt; c++ ) {
    for( uint e=FD_VOLATILE_CONST( chain[ c ] ); e!=UINT_MAX; e=FD_VOLATILE_CONST( pool[ e ].next ) ) {
      if( (ulong)e>=cut ) continue; /* inserted by a later root */
      if( !fd_rng_uint_roll( g_rng, 4U ) ) op( db );
      ulong lamports; int exec; uchar owner[ 32 ]; ulong data_len;
      int rc = fd_accdb_read_one_snap( db->accdb, g, pool[ e ].pubkey, &lamports, &exec, owner, data, &data_len );
      if( rc==FD_ACCDB_READ_ONE_NOCACHE_MISS ) { memset( owner, 0, 32UL ); data_len = 0UL; lamports = 0UL; }
      emit( pool[ e ].pubkey, lamports, owner, data, data_len );
    }
  }
}

/* check compares the produced set with the oracle.  A full holds the
   funded accounts; an incremental every account changed since its
   full, a closed one as a tombstone. */

static void
check( acct_t const * oracle,
       int const *    changed ) {
  for( ulong k=0UL; k<KEY_CNT; k++ ) {
    int want = changed ? changed[ k ] : !!oracle[ k ].lamports;
    if( !want ) { FD_TEST( !g_out_seen[ k ] ); continue; }
    FD_TEST( g_out_seen[ k ] );
    acct_t const * a = &g_out[ k ];
    acct_t const * o = &oracle[ k ];
    FD_TEST( a->lamports==o->lamports );
    if( !o->lamports ) continue;
    FD_TEST( a->owner==o->owner && a->data_len==o->data_len && ( !o->data_len || a->fill==o->fill ) );
  }
}

/* load writes the produced set into db2 as a snapshot load does: at the
   root for a full, on a child fork of it for an incremental (then
   rooted). */

static void
load( db_t * db2,
      int    incr ) {
  fd_accdb_fork_id_t fork = SENTINEL;
  if( incr ) fork = fd_accdb_attach_child( db2->accdb, db2->root );
  fd_accdb_snapshot_load_begin( db2->accdb );
  static uchar rec[ sizeof(fd_accdb_disk_meta_t)+DATA_MAX ];
  for( ulong k=0UL; k<KEY_CNT; k++ ) {
    if( !g_out_seen[ k ] ) continue;
    acct_t const * a = &g_out[ k ];
    ulong sz  = sizeof(fd_accdb_disk_meta_t)+a->data_len;
    ulong off = fd_accdb_snapshot_reserve_write( db2->accdb, sz, 0UL );
    fd_accdb_disk_meta_t * dm = (fd_accdb_disk_meta_t *)rec;
    memcpy( dm->pubkey, g_key[ k ], 32UL );
    dm->size       = (uint)a->data_len;
    dm->generation = 0U;
    memset( dm->owner, a->owner, 32UL );
    memset( dm+1, a->fill, a->data_len );
    FD_TEST( pwrite( db2->fd, rec, sz, (long)off )==(long)sz );
    uchar const * pks[ 1 ] = { g_key[ k ] };
    ulong slots[ 1 ] = { incr ? 2UL : 1UL }, lams[ 1 ] = { a->lamports }, lens[ 1 ] = { a->data_len }, offs[ 1 ] = { off };
    int   execs[ 1 ] = { 0 };
    ulong ignored, replaced, loaded, rl, il;
    uchar results[ 1 ];
    FD_TEST( !fd_accdb_snapshot_write_batch( db2->accdb, fork, 1UL, pks, slots, lams, lens, execs, offs, &ignored, &replaced, &loaded, &rl, &il, results ) );
  }
  fd_accdb_snapshot_load_end( db2->accdb );
  if( incr ) {
    fd_accdb_advance_root( db2->accdb, fork );
    settle( db2 );
    db2->root = fork;
  }
}

static void
check_loaded( db_t *         db2,
              acct_t const * oracle ) {
  static uchar data[ DATA_MAX ];
  for( ulong k=0UL; k<KEY_CNT; k++ ) {
    ulong lamports; int exec; uchar owner[ 32 ]; ulong data_len;
    int rc = fd_accdb_read_one_nocache( db2->accdb, db2->root, g_key[ k ], &lamports, &exec, owner, data, &data_len );
    if( !oracle[ k ].lamports ) { FD_TEST( rc==FD_ACCDB_READ_ONE_NOCACHE_MISS || !lamports ); continue; }
    FD_TEST( rc!=FD_ACCDB_READ_ONE_NOCACHE_MISS );
    FD_TEST( lamports==oracle[ k ].lamports && owner[ 0 ]==oracle[ k ].owner && data_len==oracle[ k ].data_len );
    for( ulong i=0UL; i<data_len; i++ ) FD_TEST( data[ i ]==oracle[ k ].fill );
  }
}

static void
finish( db_t * db ) {
  snap_commit( db );
  ulong n = 0UL;
  while( !fd_accdb_snapshot_idle( db->accdb ) ) { if( fd_rng_uint_roll( g_rng, 3U ) ) op( db ); else bg( db ); FD_TEST( ++n<1000000UL ); }
  FD_TEST( db->shmem->snap_gen==UINT_MAX );
}

static ulong g_keeps;
static ulong g_compactions;

static void
run_seed( ulong seed ) {
  FD_TEST( fd_rng_join( fd_rng_new( g_rng, (uint)seed, seed>>32 ) ) );
  memset( g_model, 0, sizeof(g_model) );
  db_t db[ 1 ], db2[ 1 ];
  db_new( db );
  db_new( db2 );

  /* a first full starts the delta */
  for( ulong i=0UL; i<40UL; i++ ) op( db );
  snap_start( db, FD_ACCDB_SNAPSHOT_SYNC_START_FULL );
  static acct_t oracle[ KEY_CNT ];
  memcpy( oracle, g_model, sizeof(oracle) );
  full( db, (int)fd_rng_uint_roll( g_rng, 2U ) );
  check( oracle, NULL );
  load( db2, 0 );
  check_loaded( db2, oracle );
  finish( db );

  /* an incremental on it */
  static acct_t base[ KEY_CNT ];
  memcpy( base, oracle, sizeof(base) );
  for( ulong i=0UL; i<40UL; i++ ) op( db );
  snap_start( db, FD_ACCDB_SNAPSHOT_SYNC_START_INCR );
  memcpy( oracle, g_model, sizeof(oracle) );
  incremental( db );
  /* every account an entry names is in the incremental; those changed
     since the full are among them */
  for( ulong k=0UL; k<KEY_CNT; k++ ) {
    int changed = memcmp( &oracle[ k ], &base[ k ], sizeof(acct_t) ) && ( oracle[ k ].lamports || base[ k ].lamports );
    if( changed ) FD_TEST( g_out_seen[ k ] );
  }
  check( oracle, g_out_seen );
  load( db2, 1 );
  check_loaded( db2, oracle );
  g_keeps += fd_accdb_metrics( db->accdb )->snapshot_keep_total;
  finish( db );

  /* a second full over the moved root */
  for( ulong i=0UL; i<40UL; i++ ) op( db );
  snap_start( db, FD_ACCDB_SNAPSHOT_SYNC_START_FULL );
  memcpy( oracle, g_model, sizeof(oracle) );
  full( db, (int)fd_rng_uint_roll( g_rng, 2U ) );
  check( oracle, NULL );
  finish( db );

  FD_TEST( !fd_accdb_metrics( db->accdb )->snapshot_keep_unexpected );
  g_compactions += fd_accdb_shmetrics( db->accdb )->compactions_completed;
  db_delete( db );
  db_delete( db2 );
  fd_rng_delete( fd_rng_leave( g_rng ) );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  ulong seed0    = fd_env_strip_cmdline_ulong( &argc, &argv, "--seed0",    NULL, 1UL    );
  ulong seed_cnt = fd_env_strip_cmdline_ulong( &argc, &argv, "--seed-cnt", NULL, 1000UL );
  for( ulong k=0UL; k<KEY_CNT; k++ ) { memset( g_key[ k ], 0, 32UL ); g_key[ k ][ 0 ] = 0x4B; FD_STORE( ulong, g_key[ k ]+1, k ); }
  for( ulong s=seed0; s<seed0+seed_cnt; s++ ) run_seed( s );
  FD_LOG_NOTICE(( "%lu seeds from %lu: %lu accounts from the cache, %lu from disk, %lu keeps, %lu compactions",
                  seed_cnt, seed0, g_seen_cache, g_seen_disk, g_keeps, g_compactions ));
  FD_TEST( g_seen_cache && g_seen_disk && g_keeps && g_compactions );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
