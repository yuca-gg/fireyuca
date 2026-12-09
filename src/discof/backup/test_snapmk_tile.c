/* Drives check_credit, after_credit and returnable_frag on a hand-built
   snapmk context: two snapzp links and snapmk_out in memory, a real
   accdb sync word, the snapshot file in a temporary directory.  Covers
   the commit (the CAS to DONE comes before the rename; losing it
   renames nothing) and the abort from every production state: the
   snapzp tiles get DONE and pass a barrier before anything else, the
   snaprd frags are discarded until its stream ends, then the file is
   emptied, ABORT_ACK set and FAILED published with the reason. */

#define _GNU_SOURCE
#define FD_TILE_TEST
#pragma GCC diagnostic ignored "-Wunused-function"
/* an empty status cache: the state machine around it is under test */
#include "fd_txncache_writer.h"
#define fd_txncache_writer_serialize( w, buf, buf_sz ) ( (void)(w), (void)(buf), (void)(buf_sz), 0UL )
#include "fd_snapmk_tile.c"

#include <stdlib.h>
#include <sys/mman.h>

#define ZP_CNT    (2UL)
#define OUT_DEPTH (16UL)
#define OUT_IDX   ZP_CNT
#define RD_IN     (1UL)

static fd_snapmk_t *      ctx;
static fd_stem_context_t  stem[1];
static fd_frag_meta_t *   mcaches[ ZP_CNT+1UL ];
static ulong              seqs   [ ZP_CNT+1UL ];
static ulong              depths [ ZP_CNT+1UL ];
static ulong              cr_avail[ ZP_CNT+1UL ];
static ulong              min_cr_avail;
static int                out_reliable[ ZP_CNT+1UL ] = { 1, 1, 1 };
static ulong              zp_fseq[ ZP_CNT ];
static atomic_ulong       rd_fseq;
static atomic_ulong       rd_ctl;
static atomic_ulong       file_off;
static atomic_ulong       slot_ticket;
static fd_accdb_shmem_t * shmem;
static fd_bank_t *        bank;
static char               dir[] = "/tmp/test_snapmk_tile_XXXXXX";
static ulong              out_seq0;
static int                g_snap_fd; /* the snapshot file; snapmk drops its fd when a job ends */

/* talloc is aligned_alloc with the block remembered for teardown */

static void * g_alloc[ 16 ];
static ulong  g_alloc_cnt;

static void *
talloc( ulong align,
        ulong sz ) {
  void * p = aligned_alloc( align, fd_ulong_align_up( sz, align ) );
  FD_TEST( p && g_alloc_cnt<16UL );
  g_alloc[ g_alloc_cnt++ ] = p;
  return p;
}

static fd_frag_meta_t *
mcache_new( ulong depth ) {
  void * mem = talloc( fd_mcache_align(), fd_mcache_footprint( depth, 0UL ) );
  fd_frag_meta_t * m = fd_mcache_join( fd_mcache_new( mem, depth, 0UL, 0UL ) );
  FD_TEST( m );
  return m;
}

static void
setup( void ) {
  ctx = mmap( NULL, fd_ulong_align_up( sizeof(fd_snapmk_t), 4096UL ), PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0 );
  FD_TEST( ctx!=MAP_FAILED );

  ulong zst_sz = ZSTD_estimateCStreamSize( FD_BACKUP_ZSTD_LEVEL );
  void * zst_mem = talloc( 32UL, fd_ulong_align_up( zst_sz, 32UL ) );
  ctx->zst = ZSTD_initStaticCStream( zst_mem, zst_sz );
  FD_TEST( ctx->zst );
  FD_TEST( !ZSTD_isError( ZSTD_CCtx_setParameter( ctx->zst, ZSTD_c_compressionLevel, FD_BACKUP_ZSTD_LEVEL ) ) );
  ctx->raw_buf  = (ZSTD_inBuffer ){ .src = ctx->raw,  .size = 0UL         };
  ctx->comp_buf = (ZSTD_outBuffer){ .dst = ctx->comp, .size = COMP_BUF_SZ };

  for( ulong i=0UL; i<ZP_CNT; i++ ) {
    mcaches[ i ] = mcache_new( FD_SNAPMK_ZP_DEPTH );
    depths [ i ] = FD_SNAPMK_ZP_DEPTH;
    ctx->zp_cons_fseq[ i ] = &zp_fseq[ i ];
  }
  mcaches[ OUT_IDX ] = mcache_new( OUT_DEPTH );
  depths [ OUT_IDX ] = OUT_DEPTH;
  ctx->zp_cnt = ZP_CNT;

  ulong data_sz = fd_dcache_req_data_sz( sizeof(fd_snapmk_msg_t), OUT_DEPTH, 1UL, 1 );
  void * dmem = talloc( fd_dcache_align(), fd_dcache_footprint( data_sz, 0UL ) );
  uchar * dcache = fd_dcache_join( fd_dcache_new( dmem, data_sz, 0UL ) );
  FD_TEST( dcache );
  ctx->out.out_idx  = OUT_IDX;
  ctx->out.mem      = dmem;
  ctx->out.chunk0   = fd_dcache_compact_chunk0( dmem, dcache );
  ctx->out.wmark    = fd_dcache_compact_wmark( dmem, dcache, sizeof(fd_snapmk_msg_t) );
  ctx->out.chunk    = ctx->out.chunk0;
  ctx->out.seq_prod = fd_mcache_seq_laddr( mcaches[ OUT_IDX ] );

  ctx->rd_fseq  = &rd_fseq;
  ctx->rd_ctl   = &rd_ctl;
  ctx->file_off_p              = &file_off;
  ctx->appendvec_slot_ticket_p = &slot_ticket;
  void * bmem = talloc( fd_backup_align(), fd_ulong_align_up( fd_backup_footprint( 1024UL ), fd_backup_align() ) );
  FD_TEST( fd_backup_new( bmem, 1024UL ) );
  ctx->overrun     = fd_backup_overrun( bmem );
  ctx->stats       = fd_backup_stats  ( bmem );
  ctx->visited_set = fd_backup_set    ( bmem );
  ctx->in_kind[ RD_IN ] = IN_KIND_SNAPRD;

  ulong fp = fd_accdb_shmem_footprint( 1024UL, 16UL, 16UL, 32UL, 32UL<<20, 2UL, 1UL, 0UL );
  void * smem = talloc( fd_accdb_shmem_align(), fp );
  shmem = fd_accdb_shmem_join( fd_accdb_shmem_new( smem, 1024UL, 16UL, 16UL, 32UL, 32UL<<20, 32UL<<20, 2UL, 0, 42UL, 1UL, 0UL ) );
  FD_TEST( shmem );
  ctx->accdb_shmem         = shmem;
  ctx->accdb_snapshot_sync = &shmem->snapshot_sync;

  bank = talloc( alignof(fd_bank_t), fd_ulong_align_up( sizeof(fd_bank_t), alignof(fd_bank_t) ) );
  memset( bank, 0, sizeof(fd_bank_t) );
  bank->f.slot         = 1234UL;
  bank->f.block_height = 1000UL;
  ctx->bank     = bank;
  ctx->snap.slot = bank->f.slot;

  FD_TEST( mkdtemp( dir ) );
  ctx->snap_dir_fd = open( dir, O_RDONLY|O_DIRECTORY );
  FD_TEST( ctx->snap_dir_fd>=0 );
  fd_cstr_ncpy( ctx->snap_dir, dir, sizeof(ctx->snap_dir) );
  ctx->snap_max = 1U;
  ctx->snap_idx = 0U;
  fd_cstr_ncpy( ctx->pool[ 0 ].name, ".snapshot-x0.partial", sizeof(ctx->pool[ 0 ].name) );
  ctx->pool[ 0 ].full_slot = ULONG_MAX;
  ctx->pool[ 0 ].incr_slot = ULONG_MAX;
  int fd = openat( ctx->snap_dir_fd, ctx->pool[ 0 ].name, O_RDWR|O_CREAT, 0644 );
  FD_TEST( fd>=0 );
  ctx->snap_fd = fd;
  g_snap_fd    = fd;

  stem[0] = (fd_stem_context_t) {
    .mcaches             = mcaches,
    .seqs                = seqs,
    .depths              = depths,
    .cr_avail            = cr_avail,
    .min_cr_avail        = &min_cr_avail,
    .cr_decrement_amount = 1UL,
    .out_reliable        = out_reliable,
  };
}

static void
step( ulong n ) {
  for( ulong k=0UL; k<n; k++ ) {
    if( ctx->state==SNAPMK_STATE_SLEEP ) return;  /* would wait on replay */
    for( ulong i=0UL; i<ZP_CNT+1UL; i++ ) cr_avail[ i ] = depths[ i ]-fd_ulong_min( (ulong)fd_seq_diff( seqs[ i ], i<ZP_CNT ? zp_fseq[ i ] : seqs[ i ] ), depths[ i ] );
    ctx->zp_ready = (1UL<<ZP_CNT)-1UL;
    min_cr_avail  = ULONG_MAX;
    int busy = 0, bp = 0, poll_in = 1;
    check_credit( ctx, stem, &busy, &bp );
    after_credit( ctx, stem, &poll_in, &busy );
  }
}

static ulong
file_sz( void ) {
  long sz = lseek( g_snap_fd, 0L, SEEK_END );
  FD_TEST( sz>=0L );
  return (ulong)sz;
}

static ulong *
sync_word( void ) {
  return &shmem->snapshot_sync;
}

/* last_out returns the newest snapmk_out frag, NULL if none since mark */

static fd_frag_meta_t const *
last_out( void ) {
  if( seqs[ OUT_IDX ]==out_seq0 ) return NULL;
  ulong seq = seqs[ OUT_IDX ]-1UL;
  return mcaches[ OUT_IDX ]+fd_mcache_line_idx( seq, OUT_DEPTH );
}

static int
rd_frag( ulong seq,
         ulong orig,
         int   eom ) {
  return returnable_frag( ctx, RD_IN, seq, orig==FD_BACKUP_ORIG_DISK_END, 0UL, 0UL, fd_frag_meta_ctl( orig, 0, eom, 0 ), 0UL, 0UL, stem );
}

/* abort_case aborts a snapshot found in state with the accdb's reason.
   zp_started: START went to the snapzp tiles; rd_active: snaprd was
   woken; written: bytes already in the file. */

static void
abort_case( uint  state,
            int   zp_started,
            int   rd_active,
            ulong written,
            ulong reason ) {
  FD_TEST( !ftruncate( ctx->snap_fd, 0L ) );
  static uchar junk[ 8192 ];
  FD_TEST( pwrite( ctx->snap_fd, junk, written, 0L )==(long)written );
  ctx->snap_idx   = 0U;
  ctx->pool_sz[ 0 ] = written;
  ctx->zp_started = zp_started;
  ctx->rd_active  = rd_active;
  ctx->state      = state;
  ctx->metrics.snapshots_aborted[ reason ] = 0UL;
  ulong zp_seq0[ ZP_CNT ];
  for( ulong i=0UL; i<ZP_CNT; i++ ) { zp_seq0[ i ] = seqs[ i ]; zp_fseq[ i ] = seqs[ i ]; }
  out_seq0 = seqs[ OUT_IDX ];
  ulong rd_seq = 77UL;

  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_WORD( FD_ACCDB_SNAPSHOT_SYNC_ABORT, reason );
  step( 1UL );
  FD_TEST( ctx->state==SNAPMK_STATE_ABORT && ctx->abort_reason==reason );
  step( 4UL );
  if( zp_started ) {
    for( ulong i=0UL; i<ZP_CNT; i++ ) {
      FD_TEST( seqs[ i ]==zp_seq0[ i ]+1UL );
      fd_frag_meta_t const * m = mcaches[ i ]+fd_mcache_line_idx( zp_seq0[ i ], FD_SNAPMK_ZP_DEPTH );
      FD_TEST( fd_frag_meta_ctl_orig( m->ctl )==FD_BACKUP_ORIG_DONE );
    }
    /* nothing past the barrier until every snapzp consumed DONE */
    FD_TEST( ctx->state==SNAPMK_STATE_ABORT && fd_accdb_snapshot_sync_state( sync_word() )==FD_ACCDB_SNAPSHOT_SYNC_ABORT );
    FD_TEST( file_sz()==written && !last_out() );
    if( rd_active ) FD_TEST( rd_frag( rd_seq, FD_BACKUP_ORIG_DISK_FRAG, 0 )==1 ); /* snapzp may read it still */
    zp_fseq[ 0 ] = seqs[ 0 ];
    step( 2UL );
    FD_TEST( ctx->state==SNAPMK_STATE_ABORT && file_sz()==written );
    zp_fseq[ 1 ] = seqs[ 1 ];
  } else {
    for( ulong i=0UL; i<ZP_CNT; i++ ) FD_TEST( seqs[ i ]==zp_seq0[ i ] );
  }
  step( 2UL );
  if( rd_active ) {
    /* the file and the ack wait for snaprd's stream to end */
    step( 4UL );
    FD_TEST( ctx->state==SNAPMK_STATE_ABORT && file_sz()==written );
    FD_TEST( fd_accdb_snapshot_sync_state( sync_word() )==FD_ACCDB_SNAPSHOT_SYNC_ABORT );
    FD_TEST( !rd_frag( rd_seq, FD_BACKUP_ORIG_DISK_FRAG, 0 ) );
    FD_TEST( atomic_load( &rd_fseq )==rd_seq+1UL );
    step( 2UL );
    FD_TEST( ctx->state==SNAPMK_STATE_ABORT );
    FD_TEST( !rd_frag( rd_seq+1UL, FD_BACKUP_ORIG_DISK_END, 1 ) );
    FD_TEST( atomic_load( &rd_fseq )==rd_seq+2UL && !ctx->rd_active );
  }
  step( 6UL );
  FD_TEST( ctx->state==SNAPMK_STATE_SLEEP );
  FD_TEST( file_sz()==0UL && !ctx->pool_sz[ 0 ] );
  FD_TEST( fd_accdb_snapshot_sync_state ( sync_word() )==FD_ACCDB_SNAPSHOT_SYNC_ABORT_ACK );
  FD_TEST( fd_accdb_snapshot_sync_reason( sync_word() )==reason );
  fd_frag_meta_t const * m = last_out();
  FD_TEST( m && m->sig==FD_SNAPMK_MSG_FAILED );
  fd_snapmk_msg_failed_t const * failed = fd_chunk_to_laddr_const( ctx->out.mem, m->chunk );
  FD_TEST( failed->reason==reason && failed->slot==bank->f.slot );
  FD_TEST( ctx->metrics.snapshots_aborted[ reason ]==1UL );
  FD_TEST( ctx->snap_fd==-1 && ctx->snap_idx==UINT_MAX );
  ctx->snap_fd = g_snap_fd;
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_IDLE;
}

/* A snapshot aborted by snapmk itself before its pipeline started (the
   generation check) only acks and reports. */

static void
test_abort_gen_mismatch( void ) {
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_RUNNING;
  out_seq0 = seqs[ OUT_IDX ];
  ctx->zp_started = 0;
  ctx->rd_active  = 0;
  int fd = ctx->snap_fd;
  ctx->snap_fd  = -1;
  ctx->snap_idx = UINT_MAX;
  ctx->state    = SNAPMK_STATE_IDLE;
  snapmk_abort( ctx, FD_ACCDB_SNAP_FAIL_GEN_MISMATCH );
  FD_TEST( ctx->state==SNAPMK_STATE_ABORT );
  step( 4UL );
  FD_TEST( ctx->state==SNAPMK_STATE_SLEEP );
  FD_TEST( fd_accdb_snapshot_sync_state ( sync_word() )==FD_ACCDB_SNAPSHOT_SYNC_ABORT_ACK );
  FD_TEST( fd_accdb_snapshot_sync_reason( sync_word() )==FD_ACCDB_SNAP_FAIL_GEN_MISMATCH );
  fd_frag_meta_t const * m = last_out();
  FD_TEST( m && m->sig==FD_SNAPMK_MSG_FAILED );
  ctx->snap_fd = fd;
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_IDLE;
}

/* With snapmk_abort, the accdb tile's earlier abort keeps its reason. */

static void
test_abort_keeps_accdb_reason( void ) {
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_WORD( FD_ACCDB_SNAPSHOT_SYNC_ABORT, FD_ACCDB_SNAP_FAIL_KEEP_BYTES );
  ctx->state = SNAPMK_STATE_ACCDB_CACHE;
  snapmk_abort( ctx, FD_ACCDB_SNAP_FAIL_PRODUCER );
  FD_TEST( ctx->abort_reason==FD_ACCDB_SNAP_FAIL_KEEP_BYTES );
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_IDLE;
  ctx->state = SNAPMK_STATE_SLEEP;
}

/* EOF_MARKER: the commit CAS, then the rename.  Lost (the accdb tile
   aborted), the file keeps its partial name and the abort runs. */

static int
name_exists( char const * name ) {
  return !faccessat( ctx->snap_dir_fd, name, F_OK, 0 );
}

static void
test_commit( int won ) {
  ctx->snap_fd = g_snap_fd;
  FD_TEST( !ftruncate( ctx->snap_fd, 0L ) );
  FD_TEST( !lseek( ctx->snap_fd, 0L, SEEK_SET ) );
  ctx->snap_idx   = 0U;
  ctx->zp_started = 0;
  ctx->rd_active  = 0;
  ctx->state      = SNAPMK_STATE_EOF_MARKER;
  ctx->raw_buf.size = ctx->raw_buf.pos = 0UL;
  ctx->comp_buf.pos = 0UL;
  FD_TEST( !ZSTD_isError( ZSTD_CCtx_reset( ctx->zst, ZSTD_reset_session_only ) ) );
  fd_cstr_ncpy( ctx->final_name, "snapshot-1234-test.tar.zst", sizeof(ctx->final_name) );
  shmem->snapshot_sync = won ? FD_ACCDB_SNAPSHOT_SYNC_RUNNING
                             : FD_ACCDB_SNAPSHOT_SYNC_WORD( FD_ACCDB_SNAPSHOT_SYNC_ABORT, FD_ACCDB_SNAP_FAIL_KEEP_ACCOUNTS );
  int busy = 0, poll_in = 1;
  after_credit( ctx, stem, &poll_in, &busy );
  if( won ) {
    FD_TEST( fd_accdb_snapshot_sync_state( sync_word() )==FD_ACCDB_SNAPSHOT_SYNC_DONE );
    FD_TEST( ctx->state==SNAPMK_STATE_DONE );
    FD_TEST( name_exists( "snapshot-1234-test.tar.zst" ) && !name_exists( ".snapshot-x0.partial" ) );
    FD_TEST( !strcmp( ctx->pool[ 0 ].name, "snapshot-1234-test.tar.zst" ) );
    FD_TEST( renameat( ctx->snap_dir_fd, "snapshot-1234-test.tar.zst", ctx->snap_dir_fd, ".snapshot-x0.partial" )==0 );
    fd_cstr_ncpy( ctx->pool[ 0 ].name, ".snapshot-x0.partial", sizeof(ctx->pool[ 0 ].name) );
    ctx->pool[ 0 ].full_slot = ULONG_MAX;
    ctx->snap_fd = g_snap_fd;
    ctx->state = SNAPMK_STATE_SLEEP;
  } else {
    FD_TEST( ctx->state==SNAPMK_STATE_ABORT );
    FD_TEST( fd_accdb_snapshot_sync_state( sync_word() )==FD_ACCDB_SNAPSHOT_SYNC_ABORT );
    FD_TEST( !name_exists( "snapshot-1234-test.tar.zst" ) && name_exists( ".snapshot-x0.partial" ) );
    out_seq0 = seqs[ OUT_IDX ];
    step( 6UL );
    FD_TEST( ctx->state==SNAPMK_STATE_SLEEP && file_sz()==0UL );
    FD_TEST( fd_accdb_snapshot_sync_state( sync_word() )==FD_ACCDB_SNAPSHOT_SYNC_ABORT_ACK );
    ctx->snap_fd = g_snap_fd;
  }
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_IDLE;
}

/* The status cache is written before the accounts.  Once it is, the
   snapshot releases the bank (RELEASED, then ctx->bank is NULL) before
   its first account job, and the snapzp tiles write from the aligned
   end of the file. */

static void
test_release_order( int incremental ) {
  ctx->snap_fd = g_snap_fd;
  FD_TEST( !ftruncate( ctx->snap_fd, 0L ) );
  FD_TEST( !lseek( ctx->snap_fd, 0L, SEEK_SET ) );
  static uchar hdr[ 1536 ];
  FD_TEST( write( ctx->snap_fd, hdr, sizeof(hdr) )==(long)sizeof(hdr) ); /* tar headers and manifest */
  ctx->snap_idx    = 0U;
  ctx->incremental = incremental;
  ctx->bank        = bank;
  ctx->raw_buf.size = ctx->raw_buf.pos = 0UL;
  ctx->comp_buf.pos = 0UL;
  ctx->status_cache_sz = ctx->status_cache_expected_sz = 0UL;
  FD_TEST( !ZSTD_isError( ZSTD_CCtx_reset( ctx->zst, ZSTD_reset_session_only ) ) );
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_RUNNING;
  out_seq0   = seqs[ OUT_IDX ];
  ctx->state = SNAPMK_STATE_STATUS_CACHE;
  int busy = 0, poll_in = 1;
  after_credit( ctx, stem, &poll_in, &busy );
  ulong off = atomic_load( &file_off );
  FD_TEST( off>=file_sz() && fd_ulong_is_aligned( off, 4096UL ) );
  fd_frag_meta_t const * m = last_out();
  FD_TEST( ctx->state==( incremental ? SNAPMK_STATE_ACCDB_DELTA : SNAPMK_STATE_ACCDB_CACHE ) && !ctx->bank );
  FD_TEST( m && m->sig==FD_SNAPMK_MSG_RELEASED );
  FD_TEST( ((fd_snapmk_msg_released_t const *)fd_chunk_to_laddr_const( ctx->out.mem, m->chunk ))->slot==bank->f.slot );
  ctx->bank  = bank;
  ctx->state = SNAPMK_STATE_SLEEP;
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_IDLE;
}

/* A full's disk pass: snaprd's capture narrows the compaction hold to
   the captured partitions (bits, then MAP); a partition's last frag
   (eom) releases it; DISK_END(sig 0) ends the pass. */

static void
test_capture_release( void ) {
  /* a snaprd dcache region: frags are read through their full type */
  static uchar rd_mem[ 128UL+2UL*sizeof(fd_backup_capture_msg_t) ] __attribute__((aligned(64)));
  ulong dm_off = fd_ulong_align_up( 64UL+sizeof(fd_backup_capture_msg_t), 64UL );
  ctx->rd_in_mem = (fd_wksp_t *)rd_mem;
  memset( ctx->accparse, 0, sizeof(fd_snapmk_accparse_t) );
  memset( shmem->snap_held, 0, sizeof(shmem->snap_held) );
  shmem->snap_hold     = FD_ACCDB_SNAP_HOLD_ALL;
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_RUNNING;
  ctx->incremental  = 0;
  ctx->rd_active    = 1;
  ctx->disk_out_idx = -1;
  ctx->state        = SNAPMK_STATE_ACCDB_DISK;
  ctx->zp_ready     = (1UL<<ZP_CNT)-1UL;
  for( ulong i=0UL; i<ZP_CNT+1UL; i++ ) cr_avail[ i ] = depths[ i ];

  fd_backup_capture_msg_t * cap = (fd_backup_capture_msg_t *)( rd_mem+64UL );
  cap->cnt = 2U; cap->part[ 0 ] = 3; cap->part[ 1 ] = 70;
  ulong cap_sz = offsetof( fd_backup_capture_msg_t, part )+2UL*sizeof(ushort);
  FD_TEST( !returnable_frag( ctx, RD_IN, 10UL, 0UL, 1UL, cap_sz, fd_frag_meta_ctl( FD_BACKUP_ORIG_DISK_CAPTURE, 0, 1, 0 ), 0UL, cap_sz, stem ) );
  FD_TEST( shmem->snap_hold==FD_ACCDB_SNAP_HOLD_MAP );
  FD_TEST( shmem->snap_held[ 0 ]==( 1UL<<3 ) && shmem->snap_held[ 1 ]==( 1UL<<6 ) );

  /* partition 3's one frag: a record of a later generation, eom */
  fd_accdb_disk_meta_t * dm = (fd_accdb_disk_meta_t *)( rd_mem+dm_off );
  memset( dm, 0, sizeof(fd_accdb_disk_meta_t) );
  dm->generation = UINT_MAX;
  ulong sig = 3UL*shmem->partition_sz;
  FD_TEST( !returnable_frag( ctx, RD_IN, 11UL, sig, dm_off/64UL, 0UL, fd_frag_meta_ctl( FD_BACKUP_ORIG_DISK_FRAG, 0, 1, 0 ), 0UL, sizeof(fd_accdb_disk_meta_t), stem ) );
  FD_TEST( shmem->snap_held[ 0 ]==0UL && shmem->snap_held[ 1 ]==( 1UL<<6 ) );
  FD_TEST( ctx->state==SNAPMK_STATE_ACCDB_DISK && ctx->rd_active );

  FD_TEST( !returnable_frag( ctx, RD_IN, 12UL, 0UL, 0UL, 0UL, fd_frag_meta_ctl( FD_BACKUP_ORIG_DISK_END, 0, 1, 0 ), 0UL, 0UL, stem ) );
  FD_TEST( ctx->state==SNAPMK_STATE_ACCDB_DISK_FLUSH && !ctx->rd_active );

  /* DISK_END(sig 1): wait for check_credit to see the abort */
  ctx->state = SNAPMK_STATE_ACCDB_DISK;
  FD_TEST( returnable_frag( ctx, RD_IN, 13UL, 1UL, 0UL, 0UL, fd_frag_meta_ctl( FD_BACKUP_ORIG_DISK_END, 0, 1, 0 ), 0UL, 0UL, stem )==1 );
  ctx->state = SNAPMK_STATE_SLEEP;
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_IDLE;
}

/* The snapshots filesystem running low aborts the snapshot with reason
   PRODUCER: below min_free_bytes (fstatfs), or an ENOSPC of snapmk's
   own write; with the end marker's write failed it does not commit. */

static void
test_fs_low( void ) {
  ctx->snap_fd    = g_snap_fd;
  ctx->snap_idx   = 0U;
  ctx->zp_started = 0;
  ctx->rd_active  = 0;
  out_seq0 = seqs[ OUT_IDX ];

  shmem->snapshot_sync  = FD_ACCDB_SNAPSHOT_SYNC_RUNNING;
  ctx->state            = SNAPMK_STATE_ACCDB_CACHE;
  ctx->min_free_bytes   = ULONG_MAX;
  ctx->free_check_ticks = 0L;
  step( 8UL );
  FD_TEST( ctx->state==SNAPMK_STATE_SLEEP );
  FD_TEST( fd_accdb_snapshot_sync_reason( sync_word() )==FD_ACCDB_SNAP_FAIL_PRODUCER );
  ctx->min_free_bytes = 0UL;

  /* free space plenty: nothing happens */
  ctx->snap_fd = g_snap_fd; ctx->snap_idx = 0U;
  shmem->snapshot_sync  = FD_ACCDB_SNAPSHOT_SYNC_RUNNING;
  ctx->state            = SNAPMK_STATE_ACCDB_CACHE_FINISH;
  ctx->free_check_ticks = 0L;
  int busy = 0, bp = 0;
  check_credit( ctx, stem, &busy, &bp );
  FD_TEST( ctx->state==SNAPMK_STATE_ACCDB_CACHE_FINISH );

  /* a failed write of snapmk's own */
  ctx->write_err = ENOSPC;
  step( 8UL );
  FD_TEST( ctx->state==SNAPMK_STATE_SLEEP );
  FD_TEST( fd_accdb_snapshot_sync_reason( sync_word() )==FD_ACCDB_SNAP_FAIL_PRODUCER );

  /* a snapzp tile's write failed (fd_backup_worker_stats_t::write_err) */
  ctx->snap_fd = g_snap_fd; ctx->snap_idx = 0U;
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_RUNNING;
  ctx->state     = SNAPMK_STATE_ACCDB_DISK_FLUSH;
  ctx->write_err = 0;
  ctx->stats->worker[ 1 ].write_err = ENOSPC;
  step( 8UL );
  FD_TEST( ctx->state==SNAPMK_STATE_SLEEP );
  FD_TEST( fd_accdb_snapshot_sync_reason( sync_word() )==FD_ACCDB_SNAP_FAIL_PRODUCER );
  ctx->stats->worker[ 1 ].write_err = 0UL;

  /* the end marker's write failed: no commit, abort */
  ctx->snap_fd = g_snap_fd; ctx->snap_idx = 0U;
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_RUNNING;
  ctx->write_err = ENOSPC;
  ctx->state     = SNAPMK_STATE_EOF_MARKER;
  ctx->raw_buf.size = ctx->raw_buf.pos = 0UL;
  int poll_in = 1;
  after_credit( ctx, stem, &poll_in, &busy );
  FD_TEST( ctx->state==SNAPMK_STATE_ABORT );
  FD_TEST( fd_accdb_snapshot_sync_reason( sync_word() )==FD_ACCDB_SNAP_FAIL_PRODUCER );
  step( 8UL );
  FD_TEST( ctx->state==SNAPMK_STATE_SLEEP );
  ctx->write_err = 0;
  ctx->snap_fd   = g_snap_fd;
  shmem->snapshot_sync = FD_ACCDB_SNAPSHOT_SYNC_IDLE;
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  setup();

  /* every production state, with what it has started by then */
  for( uint s=SNAPMK_STATE_START; s<=SNAPMK_STATE_EOF_MARKER; s++ ) {
    int rd = s==SNAPMK_STATE_ACCDB_DISK;
    abort_case( s, 1, rd, 4096UL, FD_ACCDB_SNAP_FAIL_KEEP_ACCOUNTS );
  }
  abort_case( SNAPMK_STATE_START, 0, 0, 0UL, FD_ACCDB_SNAP_FAIL_INDEX_FULL );
  abort_case( SNAPMK_STATE_ACCDB_DISK, 1, 1, 8192UL, FD_ACCDB_SNAP_FAIL_KEEP_BYTES );
  test_abort_gen_mismatch();
  test_abort_keeps_accdb_reason();
  test_commit( 1 );
  test_commit( 0 );
  test_release_order( 0 );
  test_release_order( 1 );
  test_capture_release();
  test_fs_low();

  close( ctx->snap_fd );
  FD_TEST( !unlinkat( ctx->snap_dir_fd, ".snapshot-x0.partial", 0 ) );
  close( ctx->snap_dir_fd );
  FD_TEST( !rmdir( dir ) );
  for( ulong i=0UL; i<g_alloc_cnt; i++ ) free( g_alloc[ i ] );
  FD_TEST( !munmap( ctx, fd_ulong_align_up( sizeof(fd_snapmk_t), 4096UL ) ) );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
