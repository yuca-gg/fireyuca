/* test_yucacl_tile: the yucacl tile's stem callbacks, as built.  While
   the block moves between pack and a builder and pack (or gossip) has
   yet to move on, after_credit polls them again soon; that poll wakes
   the tile without stepping its sessions (a step reads both sockets),
   and a poll that came due while the tile could not run after_credit
   (backpressured) no longer keeps it from parking. */

#include "fd_yucacl_tile.c"

#include <stdlib.h>
#include <sys/socket.h>
#include <unistd.h>

static fd_yucacl_tile_t ctx[1];
static ulong            status_mem[ 128 ] __attribute__((aligned(128)));
static ulong            gen_mem   [ 128 ] __attribute__((aligned(128)));
static ulong            waker_mem [ 128 ] __attribute__((aligned(128)));

FD_STATIC_ASSERT( sizeof(status_mem)>=FD_FSEQ_FOOTPRINT, fseq_mem );

/* The result links of the order tests: in 0 pack_yucacl, 1 execle_yucacl,
   2 poh_yucacl, heap mcaches and dcaches the test publishes to */

#define T_DEPTH (4096UL)

static void *           t_mcache_mem[ 3 ];
static fd_frag_meta_t * t_mcache    [ 3 ];
static uchar *          t_dcache_mem[ 3 ];
static ulong            t_pub_seq   [ 3 ];
static ulong            t_pub_chunk [ 3 ];

static void
t_links( void ) {
  for( ulong i=0UL; i<3UL; i++ ) {
    free( t_mcache_mem[ i ] ); free( t_dcache_mem[ i ] );
    t_mcache_mem[ i ] = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( T_DEPTH, 0UL ) );
    t_mcache[ i ]     = fd_mcache_join( fd_mcache_new( t_mcache_mem[ i ], T_DEPTH, 0UL, 0UL ) );
    ulong data_sz     = fd_dcache_req_data_sz( sizeof(fd_yucacl_result_t), T_DEPTH, 1UL, 1 );
    t_dcache_mem[ i ] = aligned_alloc( fd_dcache_align(), fd_ulong_align_up( fd_dcache_footprint( data_sz, 0UL ), fd_dcache_align() ) );
    uchar * dcache    = fd_dcache_join( fd_dcache_new( t_dcache_mem[ i ], data_sz, 0UL ) );
    FD_TEST( t_mcache[ i ] && dcache );
    ctx->in_kind         [ i ] = i ? FD_YUCACL_IN_KIND_RESULT : FD_YUCACL_IN_KIND_PACK;
    ctx->result_in_src   [ i ] = (uchar)i; /* FD_YUCACL_SRC_PACK, _EXECLE, _MOTOR */
    ctx->result_in_mcache[ i ] = t_mcache[ i ];
    ctx->result_in_mem   [ i ] = (fd_wksp_t *)t_dcache_mem[ i ];
    ctx->result_in_chunk0[ i ] = fd_dcache_compact_chunk0( t_dcache_mem[ i ], dcache );
    ctx->result_in_wmark [ i ] = fd_dcache_compact_wmark ( t_dcache_mem[ i ], dcache, sizeof(fd_yucacl_result_t) );
    ctx->result_in_seq   [ i ] = 0UL;
    ctx->result_held_seq [ i ] = ULONG_MAX;
    ctx->ord_held_seq    [ i ] = ULONG_MAX;
    t_pub_seq  [ i ] = 0UL;
    t_pub_chunk[ i ] = ctx->result_in_chunk0[ i ];
  }
  ctx->in_cnt   = 3UL;
  ctx->ord_next = 0U;
  memset( ctx->ord_seen, 0, sizeof(ctx->ord_seen) );
}

static ulong
hist_cnt( fd_histf_t * h ) {
  ulong n = 0UL;
  for( ulong i=0UL; i<FD_HISTF_BUCKET_CNT; i++ ) n += fd_histf_cnt( h, i );
  return n;
}

/* t_pub publishes on link i the answer ord of the batch seq_id ord */

static void
t_pub( ulong i,
       uint  ord,
       int   committed ) {
  fd_yucacl_result_t res = fd_yucacl_result_sched_err( ord, 7, 40UL, 1, yuca_types_SchedulingError_CONTAINER_FULL );
  if( committed ) res = (fd_yucacl_result_t){ .seq_id = ord, .scheduler_gen = 7, .slot = 40UL, .txn_cnt = 1, .execution_success = 1,
                                              .scheduling_error = FD_YUCACL_SCHED_ERR_NONE, .sanitize_success = { 1 } };
  res.ord = ord;
  *(fd_yucacl_result_t *)fd_chunk_to_laddr( t_dcache_mem[ i ], t_pub_chunk[ i ] ) = res;
  fd_mcache_publish( t_mcache[ i ], T_DEPTH, t_pub_seq[ i ], FD_YUCACL_RESULT_SIG( 7, ord, committed ), t_pub_chunk[ i ],
                     sizeof(fd_yucacl_result_t), 0UL, 0UL, fd_frag_meta_ts_comp( fd_tickcount() ) );
  t_pub_seq[ i ]++;
  t_pub_chunk[ i ] = fd_dcache_compact_next( t_pub_chunk[ i ], sizeof(fd_yucacl_result_t), ctx->result_in_chunk0[ i ], ctx->result_in_wmark[ i ] );
}

/* t_poll is one stem visit to link i: the frag at the tile's next seq,
   if any, through the callbacks.  Returns 1 if the tile read it. */

static int
t_poll( ulong i ) {
  ulong seq = ctx->result_in_seq[ i ];
  fd_frag_meta_t const * m = t_mcache[ i ] + fd_mcache_line_idx( seq, T_DEPTH );
  if( m->seq!=seq ) return 0;
  if( before_frag( ctx, i, seq, m->sig ) ) return 0;
  during_frag( ctx, i, seq, m->sig, m->chunk, m->sz, m->ctl );
  fd_stem_context_t stem[1] = {{0}};
  after_frag( ctx, i, seq, m->sig, m->sz, m->tsorig, m->tspub, stem );
  return 1;
}

/* t_step is one before_credit, its credits t_cr.  Returns 1 if it
   stepped the sessions. */

static ulong t_cr = ULONG_MAX;

static int
t_step( void ) {
  fd_stem_context_t stem[1] = {{ .min_cr_avail = &t_cr, .now = fd_tickcount() }};
  int busy = 0;
  ctx->fanout_due = 0;
  before_credit( ctx, stem, &busy );
  return ctx->fanout_due;
}

/* The links of the leader's own transactions, of pack's slot counts
   and of replay's messages: in 3 dedup_resolv, 4 yucacl_slot, 5
   replay_slot, one frag of x_mtu bytes per mcache line */

#define X_DEPTH (64UL)
#define X_MTU   (FD_TPU_PARSED_MTU)

static uchar            x_mcache_mem[ 3 ][ FD_MCACHE_FOOTPRINT( X_DEPTH, 0UL ) ] __attribute__((aligned(FD_MCACHE_ALIGN)));
static fd_frag_meta_t * x_mcache    [ 3 ];
static uchar            x_data      [ 3 ][ (X_DEPTH+1UL)*X_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
static ulong            x_pub_seq   [ 3 ];
static ulong            x_read_seq  [ 3 ];

static void
x_links( void ) {
  for( ulong j=0UL; j<3UL; j++ ) {
    ulong i = 3UL+j;
    x_mcache[ j ] = fd_mcache_join( fd_mcache_new( x_mcache_mem[ j ], X_DEPTH, 0UL, 0UL ) );
    FD_TEST( x_mcache[ j ] );
    ctx->in_kind         [ i ] = j==2UL ? FD_YUCACL_IN_KIND_REPLAY : j ? FD_YUCACL_IN_KIND_SLOT : FD_YUCACL_IN_KIND_TXN;
    ctx->result_in_mcache[ i ] = NULL;
    ctx->result_in_mem   [ i ] = (fd_wksp_t *)x_data[ j ];
    ctx->result_in_chunk0[ i ] = 0UL;
    ctx->result_in_wmark [ i ] = ( X_DEPTH*X_MTU )>>FD_CHUNK_LG_SZ;
    x_pub_seq[ j ] = x_read_seq[ j ] = 0UL;
  }
  ctx->txn_in_mcache    = x_mcache[ 0 ];
  ctx->txn_in_seq       = 0UL;
  ctx->replay_in_mem    = ctx->result_in_mem   [ 5 ];
  ctx->replay_in_chunk0 = ctx->result_in_chunk0[ 5 ];
  ctx->replay_in_wmark  = ctx->result_in_wmark [ 5 ];
  ctx->in_cnt           = 6UL;
}

/* x_pub publishes sz bytes at frag on link 3+j with sig.  x_poll is
   one stem visit to it, as t_poll. */

static void
x_pub( ulong        j,
       void const * frag,
       ulong        sz,
       ulong        sig ) {
  ulong chunk = ( ( x_pub_seq[ j ] % X_DEPTH )*X_MTU )>>FD_CHUNK_LG_SZ;
  fd_memcpy( fd_chunk_to_laddr( x_data[ j ], chunk ), frag, sz );
  fd_mcache_publish( x_mcache[ j ], X_DEPTH, x_pub_seq[ j ], sig, chunk, sz, 0UL, 0UL, fd_frag_meta_ts_comp( fd_tickcount() ) );
  x_pub_seq[ j ]++;
}

static int
x_poll( ulong j ) {
  ulong seq = x_read_seq[ j ];
  fd_frag_meta_t const * m = x_mcache[ j ] + fd_mcache_line_idx( seq, X_DEPTH );
  if( m->seq!=seq ) return 0;
  x_read_seq[ j ]++;
  if( before_frag( ctx, 3UL+j, seq, m->sig ) ) return 0;
  during_frag( ctx, 3UL+j, seq, m->sig, m->chunk, m->sz, m->ctl );
  fd_stem_context_t stem[1] = {{0}};
  after_frag( ctx, 3UL+j, seq, m->sig, m->sz, m->tsorig, m->tspub, stem );
  return 1;
}

/* x_txn makes the dedup_resolv frag of a legacy transaction of fee
   payer id that parses (one instruction of a readonly program), and
   returns its size */

static uchar x_frag[ FD_TPU_PARSED_MTU ] __attribute__((aligned(alignof(fd_txn_m_t))));

static ulong
x_txn( ulong id ) {
  fd_txn_m_t * txnm = (fd_txn_m_t *)x_frag;
  memset( x_frag, 0, sizeof(x_frag) );
  uchar * p = fd_txn_m_payload( txnm );
  *p++ = 1;
  memset( p, 0x5a, 64UL ); fd_memcpy( p, &id, 8UL ); p += 64;
  *p++ = 1; *p++ = 0; *p++ = 1;
  *p++ = 2;
  memset( p, 0x11, 32UL ); fd_memcpy( p, &id, 8UL ); p += 32;
  memset( p, 0x22, 32UL ); p += 32;
  memset( p, 0x33, 32UL ); p += 32;
  *p++ = 1; *p++ = 1; *p++ = 0; *p++ = 0;
  txnm->payload_sz = (ushort)( p-fd_txn_m_payload( txnm ) );
  txnm->source_tpu = FD_TXN_M_TPU_SOURCE_QUIC;
  txnm->txn_t_sz   = (ushort)fd_txn_parse( fd_txn_m_payload( txnm ), txnm->payload_sz, fd_txn_m_txn_t( txnm ), NULL );
  FD_TEST( txnm->txn_t_sz );
  return fd_txn_m_realized_footprint( txnm, 1, 0 );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  ctx->active_idx         = ULONG_MAX;
  ctx->last_active_idx    = ULONG_MAX;
  ctx->leader_state       = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX };
  ctx->verify_out.idx     = ULONG_MAX;
  ctx->gossip_out.idx     = ULONG_MAX;
  ctx->shred_out.idx      = ULONG_MAX;
  ctx->bundle_in_idx      = ULONG_MAX;
  ctx->bundle_stream_cnt  = 1UL;
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) ctx->session[ i ].tcp_sock = -1;
  ctx->next_step_deadline  = LONG_MAX;
  ctx->block_poll_deadline = LONG_MAX;
  fd_clock_tile_init( ctx->clock );
  ctx->status     = fd_fseq_join( fd_fseq_new( status_mem, ULONG_MAX ) );
  ctx->gen        = fd_fseq_join( fd_fseq_new( gen_mem,    ULONG_MAX ) );
  ctx->waker_fseq = fd_fseq_join( fd_fseq_new( waker_mem,  0UL       ) );
  FD_TEST( ctx->status && ctx->gen && ctx->waker_fseq );
  fd_yucacl_block_init( ctx );

  /* The builder built the block, and went away: the block goes back to
     pack, which has yet to retire the builder's pending batches */
  fd_fseq_update( ctx->status, FD_YUCACL_STATUS_OVERRIDE_ACTIVE );
  fd_yucacl_block_release( ctx );
  ulong gen = fd_fseq_query( ctx->gen );
  FD_TEST( gen & 1UL );

  fd_stem_context_t stem[1] = {{0}};
  int poll_in = 1;
  int busy    = 0;
  after_credit( ctx, stem, &poll_in, &busy );
  FD_TEST( fd_yucacl_status_query( ctx->status )==(FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING) );

  /* The poll wakes the tile soon, without stepping the sessions */
  FD_TEST( ctx->next_step_deadline==LONG_MAX );
  long due = next_deadline( ctx );
  long now = fd_tickcount();
  FD_TEST( due!=LONG_MAX );
  FD_TEST( due-now<=(long)( 2.0*(double)FD_YUCACL_BLOCK_POLL_NS*fd_tempo_tick_per_ns( NULL ) ) );

  /* A poll that came due while after_credit could not run (the tile
     backpressured) is spent by before_credit: it never pins the
     deadline in the past */
  ctx->block_poll_deadline = 1L;
  busy = 0;
  before_credit( ctx, stem, &busy );
  FD_TEST( ctx->block_poll_deadline==LONG_MAX );
  FD_TEST( next_deadline( ctx )==LONG_MAX );

  /* Pack retires them and acknowledges: the block is pack's, nothing
     left to poll */
  after_credit( ctx, stem, &poll_in, &busy );
  FD_TEST( next_deadline( ctx )!=LONG_MAX );
  fd_fseq_update( ctx->gen, gen & ~1UL );
  after_credit( ctx, stem, &poll_in, &busy );
  FD_TEST( !fd_yucacl_status_query( ctx->status ) );
  FD_TEST( ctx->metrics.release==1UL );
  FD_TEST( ctx->block_poll_deadline==LONG_MAX );
  FD_TEST( next_deadline( ctx )==LONG_MAX );

  /* Backpressure: a result for a session whose queue is full, its
     stream open, stays in its link (each frag counted once), for at most
     FD_YUCACL_RESULT_HOLD_NS; a leader state, a bundle, a result of
     another session or of a session that reconnects is taken */
  fd_yucacl_client_init( ctx );
  ctx->session_cnt = 1UL;
  fd_yucacl_session_t * sess = &ctx->session[ 0 ];
  sess->scheduler_gen = 7;
  sess->result_cnt    = FD_YUCACL_RESULT_MAX;
  sess->live          = 1;
  sess->stream        = (void *)ctx; /* open */
  ctx->in_kind[ 0 ] = FD_YUCACL_IN_KIND_PACK;
  ctx->in_kind[ 1 ] = FD_YUCACL_IN_KIND_RESULT;
  ctx->in_kind[ 2 ] = FD_YUCACL_IN_KIND_BUNDLE;
  FD_TEST( !before_frag( ctx, 0UL, 10UL, FD_YUCACL_PACK_SIG_LEADER_STATE ) );
  FD_TEST( !before_frag( ctx, 2UL, 10UL, 0UL ) );
  FD_TEST( before_frag( ctx, 0UL, 11UL, FD_YUCACL_RESULT_SIG( 7, 0, 0 ) )==-1 );
  FD_TEST( before_frag( ctx, 0UL, 11UL, FD_YUCACL_RESULT_SIG( 7, 0, 0 ) )==-1 );
  FD_TEST( before_frag( ctx, 1UL, 50UL, FD_YUCACL_RESULT_SIG( 7, 0, 0 ) )==-1 );
  FD_TEST( ctx->metrics.result_backpressured==2UL );
  FD_TEST( !before_frag( ctx, 1UL, 51UL, FD_YUCACL_RESULT_SIG( 8, 0, 0 ) ) );
  ctx->result_held_since[ 0 ] -= FD_YUCACL_RESULT_HOLD_NS;
  FD_TEST( !before_frag( ctx, 0UL, 11UL, FD_YUCACL_RESULT_SIG( 7, 0, 0 ) ) ); /* held too long: taken (dropped, the session closed) */
  sess->result_cnt = FD_YUCACL_RESULT_MAX-1UL;
  FD_TEST( !before_frag( ctx, 1UL, 50UL, FD_YUCACL_RESULT_SIG( 7, 0, 0 ) ) && ctx->result_held_seq[ 1 ]==ULONG_MAX );
  sess->result_cnt = FD_YUCACL_RESULT_MAX;
  sess->live       = 0;
  FD_TEST( !before_frag( ctx, 1UL, 52UL, FD_YUCACL_RESULT_SIG( 7, 0, 0 ) ) );
  FD_TEST( ctx->metrics.result_backpressured==2UL );

  /* The queue's peak, per leader slot */
  sess->result_cnt = 0UL;
  for( uint s=0U; s<5U; s++ ) {
    fd_yucacl_result_t r = fd_yucacl_result_sched_err( s, 7, 40UL, 1, yuca_types_SchedulingError_CONTAINER_FULL );
    fd_yucacl_result_enqueue( ctx, &r );
  }
  FD_TEST( ctx->result_queue_peak==5UL );
  fd_yucacl_leader_state_t ls = { .slot = 40UL, .slot_end_ns = 1L };
  fd_yucacl_client_leader_state( ctx, &ls, 0L );
  FD_TEST( fd_histf_sum( ctx->metrics.result_queue_peak )==5UL && ctx->result_queue_peak==5UL ); /* still queued */

  /* The leader's order: a COMMITTED waits for every answer decided
     before it, which goes at once */
  t_links();
  sess->result_cnt   = 0UL;
  sess->live         = 1;
  sess->reset_reason = -1;
  ulong reordered    = ctx->metrics.result_reordered;
  t_pub( 2UL, 1U, 1 ); /* B committed, read first ... */
  t_pub( 0UL, 0U, 0 ); /* ... before A's refusal */
  FD_TEST( !t_poll( 2UL ) && ctx->metrics.result_reordered==reordered+1UL );
  FD_TEST( !t_poll( 2UL ) && ctx->metrics.result_reordered==reordered+1UL ); /* counted once */
  FD_TEST( t_poll( 0UL ) && ctx->ord_next==1U );
  FD_TEST( t_poll( 2UL ) && ctx->ord_next==2U );
  FD_TEST( sess->result_cnt==2UL && sess->result[ 0 ].seq_id==0U && sess->result[ 1 ].seq_id==1U );
  FD_TEST( hist_cnt( ctx->metrics.result_lag[ FD_YUCACL_SRC_PACK ] )==1UL && hist_cnt( ctx->metrics.result_lag[ FD_YUCACL_SRC_MOTOR ] )==1UL );

  /* No inversion: no wait; a later refusal ahead of an earlier
     COMMITTED goes at once */
  t_pub( 2UL, 2U, 1 );
  FD_TEST( t_poll( 2UL ) && ctx->metrics.result_reordered==reordered+1UL && ctx->ord_next==3U );
  t_pub( 1UL, 4U, 0 );
  FD_TEST( t_poll( 1UL ) && ctx->ord_next==3U );
  t_pub( 2UL, 3U, 1 );
  FD_TEST( t_poll( 2UL ) && ctx->ord_next==5U );

  /* A gap: 5 never comes, the other links have nothing left: the
     COMMITTED 6 goes, and the session closes */
  t_pub( 2UL, 6U, 1 );
  FD_TEST( t_poll( 2UL ) && ctx->ord_next==7U );
  FD_TEST( ctx->metrics.result_gap[ FD_METRICS_ENUM_YUCACL_RESULT_GAP_V_CAUGHT_UP_IDX ]==1UL && ctx->metrics.result_skipped==1UL );
  FD_TEST( sess->reset_reason==FD_METRICS_ENUM_YUCACL_DISCONNECT_V_RESULT_GAP_IDX );

  /* Another link has more to read: the COMMITTED waits, up to
     FD_YUCACL_ORDER_HOLD_NS, then goes as a gap */
  sess->reset_reason = -1;
  t_pub( 2UL, 8U, 1 );
  t_pub( 1UL, 9U, 0 );  /* pending, not 7 */
  FD_TEST( !t_poll( 2UL ) );
  ctx->ord_held_since[ 2 ] -= FD_YUCACL_ORDER_HOLD_NS;
  FD_TEST( t_poll( 2UL ) && ctx->ord_next==9U );
  FD_TEST( ctx->metrics.result_gap[ FD_METRICS_ENUM_YUCACL_RESULT_GAP_V_TIMED_OUT_IDX ]==1UL && ctx->metrics.result_skipped==2UL );
  FD_TEST( sess->reset_reason==FD_METRICS_ENUM_YUCACL_DISCONNECT_V_RESULT_GAP_IDX );
  FD_TEST( t_poll( 1UL ) && ctx->ord_next==10U );

  /* Its clock waits while a link holds a result for a full queue */
  sess->reset_reason = -1;
  t_pub( 2UL, 11U, 1 );
  t_pub( 0UL, 10U, 0 );
  sess->result_cnt = FD_YUCACL_RESULT_MAX;
  FD_TEST( !t_poll( 0UL ) && ctx->result_held_seq[ 0 ]!=ULONG_MAX );
  FD_TEST( !t_poll( 2UL ) );
  ctx->ord_held_since[ 2 ] -= FD_YUCACL_ORDER_HOLD_NS;
  FD_TEST( !t_poll( 2UL ) && sess->reset_reason<0 );
  sess->result_cnt = 0UL;
  FD_TEST( t_poll( 0UL ) && t_poll( 2UL ) && ctx->ord_next==12U && sess->reset_reason<0 );

  /* A hold that timed out holds nothing after: with its link quiet, the
     clock of a later COMMITTED runs again */
  t_pub( 0UL, 12U, 0 );
  sess->result_cnt = FD_YUCACL_RESULT_MAX;
  FD_TEST( !t_poll( 0UL ) );
  ctx->result_held_since[ 0 ] -= FD_YUCACL_RESULT_HOLD_NS;
  FD_TEST( t_poll( 0UL ) && sess->reset_reason==FD_METRICS_ENUM_YUCACL_DISCONNECT_V_RESULT_DROPPED_IDX ); /* dropped, the session closes */
  sess->result_cnt   = 0UL;
  sess->reset_reason = -1;
  t_pub( 2UL, 14U, 1 );
  t_pub( 1UL, 15U, 0 ); /* pending, not 13 */
  FD_TEST( !t_poll( 2UL ) );
  ctx->ord_held_since[ 2 ] -= FD_YUCACL_ORDER_HOLD_NS;
  FD_TEST( t_poll( 2UL ) && ctx->ord_next==15U && sess->reset_reason==FD_METRICS_ENUM_YUCACL_DISCONNECT_V_RESULT_GAP_IDX );
  FD_TEST( t_poll( 1UL ) && ctx->ord_next==16U );

  /* The builder's side, at random: the producers publish in the
     leader's order but for a refusal ahead of an earlier COMMITTED, the
     tile visits the links at random; a COMMITTED is never queued before
     an earlier answer */
  fd_rng_t _rng[1];
  fd_rng_t * rng = fd_rng_join( fd_rng_new( _rng, 1U, 0UL ) );
  ulong gap0 = ctx->metrics.result_gap[ FD_METRICS_ENUM_YUCACL_RESULT_GAP_V_CAUGHT_UP_IDX ];
  ulong gap1 = ctx->metrics.result_gap[ FD_METRICS_ENUM_YUCACL_RESULT_GAP_V_TIMED_OUT_IDX ];
  for( ulong round=0UL; round<200UL; round++ ) {
    t_links();
    sess->result_cnt  = 0UL;
    sess->result_head = 0UL;
    uint  n        = 1U+fd_rng_uint_roll( rng, 1000U );
    uint  next_pub = 0U;
    uint  waiting[ 1000 ]; ulong waiting_cnt = 0UL; /* COMMITTEDs decided, not yet through motor */
    uchar queued [ 1000 ]; memset( queued, 0, sizeof(queued) );
    uchar is_commit[ 1000 ];
    ulong read = 0UL;
    while( read<n ) {
      uint r = fd_rng_uint_roll( rng, 4U );
      if( r==0U && next_pub<n ) {
        uint k = next_pub++;
        is_commit[ k ] = (uchar)!fd_rng_uint_roll( rng, 3U );
        if( is_commit[ k ] ) waiting[ waiting_cnt++ ] = k;
        else                 t_pub( fd_rng_uint_roll( rng, 2U ), k, 0 ); /* pack, or execle */
      } else if( r==1U && waiting_cnt ) {
        /* motor answers the oldest COMMITTED: every earlier number is out */
        t_pub( 2UL, waiting[ 0 ], 1 );
        memmove( waiting, waiting+1, (--waiting_cnt)*sizeof(uint) );
      } else {
        ulong i = fd_rng_uint_roll( rng, 3U );
        ulong before = sess->result_cnt;
        for( ulong j=0UL; j<3UL; j++ ) ctx->ord_held_since[ j ] = fd_yucacl_now( ctx ); /* no clock here: the timeout has its own case */
        if( t_poll( i ) && sess->result_cnt>before ) {
          fd_yucacl_result_t const * q = &sess->result[ (sess->result_head+sess->result_cnt-1UL)%FD_YUCACL_RESULT_MAX ];
          if( q->execution_success ) for( uint k=0U; k<q->ord; k++ ) FD_TEST( queued[ k ] );
          queued[ q->ord ] = 1;
          read++;
        }
        if( !fd_rng_uint_roll( rng, 4U ) ) t_step();
      }
    }
    FD_TEST( ctx->ord_next==n );
    /* every frag read: the results queued since the last step go */
    FD_TEST( !ctx->result_step_due || t_step() );
    FD_TEST( !ctx->result_step_due );
  }
  /* no gap where none was */
  FD_TEST( ctx->metrics.result_gap[ FD_METRICS_ENUM_YUCACL_RESULT_GAP_V_CAUGHT_UP_IDX ]==gap0 &&
           ctx->metrics.result_gap[ FD_METRICS_ENUM_YUCACL_RESULT_GAP_V_TIMED_OUT_IDX ]==gap1 );
  FD_LOG_NOTICE(( "order: %lu COMMITTED held for an earlier answer", ctx->metrics.result_reordered ));

  /* One step per burst: the results read go in one message once no
     result link has another frag to read */
  t_links();
  sess->result_cnt  = 0UL;
  sess->result_head = 0UL;
  ctx->result_step_due    = 0;
  ctx->next_step_deadline = LONG_MAX;
  FD_TEST( !t_step() );
  for( uint k=0U; k<3U; k++ ) t_pub( 1UL, k, 0 );
  FD_TEST( t_poll( 1UL ) && !t_step() );
  FD_TEST( t_poll( 1UL ) && !t_step() );
  FD_TEST( t_poll( 1UL ) &&  t_step() );
  FD_TEST( !t_step() ); /* once */
  FD_TEST( sess->result_cnt==3UL && ctx->next_step_deadline==LONG_MAX );

  /* A leader state still steps at once */
  fd_yucacl_leader_state_t * ls_pub = (fd_yucacl_leader_state_t *)fd_chunk_to_laddr( t_dcache_mem[ 0 ], t_pub_chunk[ 0 ] );
  *ls_pub = (fd_yucacl_leader_state_t){ .slot = 41UL, .slot_end_ns = 1L };
  ctx->pack_in_mem    = (fd_wksp_t *)t_dcache_mem[ 0 ];
  ctx->pack_in_chunk0 = ctx->result_in_chunk0[ 0 ];
  ctx->pack_in_wmark  = ctx->result_in_wmark [ 0 ];
  fd_mcache_publish( t_mcache[ 0 ], T_DEPTH, t_pub_seq[ 0 ], FD_YUCACL_PACK_SIG_LEADER_STATE, t_pub_chunk[ 0 ],
                     sizeof(fd_yucacl_leader_state_t), 0UL, 0UL, 0UL );
  t_pub_seq[ 0 ]++;
  t_pub_chunk[ 0 ] = fd_dcache_compact_next( t_pub_chunk[ 0 ], sizeof(fd_yucacl_result_t), ctx->result_in_chunk0[ 0 ], ctx->result_in_wmark[ 0 ] );
  t_pub( 1UL, 3U, 0 ); /* readable */
  FD_TEST( t_poll( 0UL ) && ctx->next_step_deadline==0L && t_step() );
  FD_TEST( t_poll( 1UL ) && t_step() );

  /* A frag held in its link waits anyway: a COMMITTED held for an
     earlier answer does not hold back the step of a refusal read
     meanwhile */
  t_pub( 0UL, 6U, 0 );
  t_pub( 2UL, 5U, 1 ); /* 4 not read yet, 6 is there to read: held */
  FD_TEST( !t_poll( 2UL ) && ctx->ord_held_seq[ 2 ]!=ULONG_MAX );
  FD_TEST( t_poll( 0UL ) && t_step() );
  t_pub( 1UL, 4U, 0 );
  FD_TEST( t_poll( 1UL ) && t_step() ); /* the COMMITTED is free now, but still marked held until read: one step early, the safe side */
  FD_TEST( t_poll( 2UL ) && ctx->ord_next==7U && t_step() );

  /* A link that overran and went quiet counts as drained */
  for( ulong k=0UL; k<T_DEPTH+1UL; k++ ) t_pub( 1UL, 100U, 0 );
  t_pub( 0UL, 7U, 0 );
  FD_TEST( t_poll( 0UL ) && t_step() );

  /* A full message steps with more to read, and so does a backpressured
     tile, which reads nothing until credits return */
  t_links();
  sess->result_cnt  = 0UL;
  sess->result_head = 0UL;
  for( uint k=0U; k<FD_YUCACL_RESULTS_PER_MSG+1U; k++ ) t_pub( 1UL, k, 0 );
  for( ulong k=1UL; k<FD_YUCACL_RESULTS_PER_MSG; k++ ) FD_TEST( t_poll( 1UL ) && !t_step() );
  FD_TEST( t_poll( 1UL ) && t_step() );
  sess->result_cnt = 0UL;
  t_pub( 1UL, FD_YUCACL_RESULTS_PER_MSG+1U, 0 );
  FD_TEST( t_poll( 1UL ) && !t_step() );
  t_cr = 0UL;
  FD_TEST( t_step() );
  t_cr = ULONG_MAX;
  FD_TEST( t_poll( 1UL ) && t_step() );

  /* Performance mode: the tile polls its epoll set itself, a ready
     socket steps the sessions, and the waker's word is not read */
  t_links();
  sess->result_cnt     = 0UL;
  ctx->result_step_due = 0;
  int ep = epoll_create1( 0 );
  int sv[ 2 ];
  FD_TEST( ep>=0 && !socketpair( AF_UNIX, SOCK_STREAM|SOCK_NONBLOCK, 0, sv ) );
  struct epoll_event ev = { .events = EPOLLIN, .data.fd = sv[ 0 ] };
  FD_TEST( !epoll_ctl( ep, EPOLL_CTL_ADD, sv[ 0 ], &ev ) );
  sess->tcp_sock           = sv[ 0 ]; /* connecting, its EPOLLOUT armed: the step leaves the set alone */
  sess->tcp_sock_connected = 0;
  sess->sock_in_epoll      = 1;
  sess->epoll_out_armed    = 1;
  ctx->epoll_fd           = ep;
  ctx->epoll_poll         = 1;
  ctx->epoll_poll_ticks   = 0L;
  ctx->epoll_poll_next    = 0L;
  ctx->next_step_deadline = LONG_MAX;
  FD_TEST( !t_step() );
  FD_TEST( 1L==write( sv[ 1 ], "x", 1UL ) );
  ulong polled = ctx->metrics.step[ FD_METRICS_ENUM_YUCACL_STEP_TRIGGER_V_POLL_IDX ];
  FD_TEST( t_step() && ctx->metrics.step[ FD_METRICS_ENUM_YUCACL_STEP_TRIGGER_V_POLL_IDX ]==polled+1UL );
  char c;
  FD_TEST( 1L==read( sv[ 0 ], &c, 1UL ) );
  FD_TEST( !t_step() );
  fd_fseq_update( ctx->waker_fseq, 1UL );
  FD_TEST( !t_step() && fd_fseq_query( ctx->waker_fseq )==1UL );
  /* at most every epoll_poll_ticks */
  ctx->epoll_poll_ticks = LONG_MAX/2L;
  FD_TEST( 1L==write( sv[ 1 ], "x", 1UL ) );
  FD_TEST( t_step() );
  FD_TEST( !t_step() ); /* still ready, the next poll not due */
  ctx->epoll_poll_next = 0L;
  FD_TEST( t_step() );
  FD_TEST( !epoll_ctl( ep, EPOLL_CTL_DEL, sv[ 0 ], NULL ) );
  close( sv[ 0 ] ); close( sv[ 1 ] );
  sess->tcp_sock = -1;

  /* A step the poll alone started drives the sessions whose socket is
     ready; a due step drives both.  The secondary's silence deadline is
     long past (left stale on purpose): only a step that drives it
     closes it. */
  FD_TEST( fd_rng_join( fd_rng_new( ctx->rng, 2U, 0UL ) ) );
  ctx->enabled     = 1;
  ctx->session_cnt = 2UL;
  int sp[ 2 ][ 2 ];
  for( ulong i=0UL; i<2UL; i++ ) {
    fd_yucacl_session_t * s = &ctx->session[ i ];
    void * mem = aligned_alloc( fd_grpc_client_align(), fd_ulong_align_up( fd_grpc_client_footprint( FD_YUCACL_BUF_MAX ), fd_grpc_client_align() ) );
    s->tile        = ctx;
    s->idx         = i;
    s->grpc_client = fd_grpc_client_new( mem, &fd_yucacl_grpc_callbacks, s->grpc_metrics, s, FD_YUCACL_BUF_MAX, 1UL+i );
    FD_TEST( s->grpc_client && !socketpair( AF_UNIX, SOCK_STREAM|SOCK_NONBLOCK, 0, sp[ i ] ) );
    s->tcp_sock           = sp[ i ][ 0 ];
    s->tcp_sock_connected = 1;
    s->reset_reason       = -1;
    s->stream             = NULL;
    s->live               = 0;
    s->last_rx            = fd_yucacl_now( ctx ) - ( i ? FD_YUCACL_SILENCE_NS+1L : 0L );
    s->sock_in_epoll      = 1;
    s->epoll_out_armed    = 0;
    ev = (struct epoll_event){ .events = EPOLLIN, .data.fd = s->tcp_sock };
    FD_TEST( !epoll_ctl( ep, EPOLL_CTL_ADD, s->tcp_sock, &ev ) );
  }
  ctx->epoll_poll_ticks   = 0L;
  ctx->epoll_poll_next    = 0L;
  ctx->next_step_deadline = LONG_MAX;
  ctx->result_step_due    = 0;
  ctx->active_idx  = ULONG_MAX;
  ctx->restep_mask = 0UL;
  FD_TEST( 1L==write( sp[ 0 ][ 1 ], "x", 1UL ) );
  FD_TEST( t_step() );
  FD_TEST( ctx->session[ 0 ].tcp_sock==sp[ 0 ][ 0 ] && ctx->session[ 1 ].tcp_sock==sp[ 1 ][ 0 ] );
  FD_TEST( ctx->restep_mask==1UL ); /* the primary made progress, and steps again alone */
  ctx->next_step_deadline = LONG_MAX; /* the stale deadline again */
  FD_TEST( t_step() );
  FD_TEST( ctx->session[ 1 ].tcp_sock==sp[ 1 ][ 0 ] );
  /* A new active session: both step again at once */
  ctx->session[ 1 ].live      = 1; /* healthy: the step makes it the active session without driving it */
  ctx->session[ 1 ].config_ok = 1;
  FD_TEST( 1L==write( sp[ 0 ][ 1 ], "y", 1UL ) );
  ctx->next_step_deadline = LONG_MAX;
  ctx->restep_mask        = 0UL;
  FD_TEST( t_step() );
  FD_TEST( ctx->active_idx==1UL && ctx->restep_mask==~0UL && next_deadline( ctx )==0L );
  ulong silence = ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_SILENCE_IDX ];
  FD_TEST( t_step() );
  FD_TEST( ctx->session[ 1 ].tcp_sock==-1 && ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_SILENCE_IDX ]==silence+1UL );
  /* A step that drives only some sessions leaves the results step due:
     the burst's last frag, overrun before the tile reads it, never
     marks it again */
  t_links();
  ctx->result_step_due = 1;
  t_pub( 1UL, 0U, 0 ); /* not drained */
  ctx->restep_mask        = 0UL;
  ctx->next_step_deadline = LONG_MAX;
  FD_TEST( 1L==write( sp[ 0 ][ 1 ], "z", 1UL ) );
  FD_TEST( t_step() && ctx->result_step_due );
  while( ctx->restep_mask ) { ctx->next_step_deadline = LONG_MAX; t_step(); }
  FD_TEST( ctx->result_step_due );
  ctx->next_step_deadline = LONG_MAX;
  FD_TEST( !t_step() );
  for( ulong k=0UL; k<T_DEPTH; k++ ) t_pub( 1UL, 0U, 0 ); /* overrun */
  FD_TEST( t_step() && !ctx->result_step_due );
  close( sp[ 0 ][ 1 ] ); close( sp[ 1 ][ 1 ] ); close( ep );
  ctx->epoll_poll = 0;
  fd_fseq_update( ctx->waker_fseq, 0UL );

  /* dedup's output.  Outside a leader window of the active builder
     the tile reads none, counts none, the block the builder's or not. */
#define LOCAL( r ) ctx->metrics.local_txn[ FD_METRICS_ENUM_YUCACL_LOCAL_TXN_V_##r##_IDX ]
  x_links();
  fd_yucacl_session_t * s0 = &ctx->session[ 0 ];
  ctx->session_cnt = 0UL; /* the steps below drive no session */
  ctx->active_idx  = 0UL;
  s0->live   = 1;
  s0->stream = (fd_grpc_h2_stream_t *)x_frag; /* open, never written to */
  s0->caps   = FD_YUCACL_CAP_FORWARD_TXNS;
  for( ulong i=0UL; i<FD_YUCACL_BUNDLE_STREAM_MAX; i++ ) s0->bundle_stream[ i ] = NULL;
  fd_fseq_update( ctx->status, FD_YUCACL_STATUS_OVERRIDE_ACTIVE );
  x_pub( 0UL, x_frag, x_txn( 1UL ), 0UL );
  FD_TEST( !x_poll( 0UL ) && ctx->txn_in_seq==1UL && !ctx->txn_cnt );
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_LOCAL_TXN_CNT; i++ ) FD_TEST( !ctx->metrics.local_txn[ i ] );

  /* In the window: no session to send a copy to, or a builder that
     takes none: counted, the frag not read. */
  fd_yucacl_txn_window( ctx, 400UL, fd_yucacl_now( ctx )+(long)10e9, 1 );
  s0->live = 0;
  x_pub( 0UL, x_frag, x_txn( 2UL ), 0UL );
  FD_TEST( !x_poll( 0UL ) && LOCAL( NO_SESSION )==1UL );
  s0->live = 1;
  s0->caps = FD_YUCACL_CAP_SLOT_REPORT;
  x_pub( 0UL, x_frag, x_txn( 3UL ), 0UL );
  FD_TEST( !x_poll( 0UL ) && LOCAL( NO_CAPABILITY )==1UL && !ctx->txn_cnt && !ctx->txn_step_due );

  /* A bundle member or a builder's transaction (sig 1) is never one of
     them: not read, not counted.  The leader's own is queued as dedup
     published it. */
  s0->caps = FD_YUCACL_CAP_FORWARD_TXNS;
  x_pub( 0UL, x_frag, x_txn( 4UL ), 1UL );
  FD_TEST( !x_poll( 0UL ) && ctx->txn_in_seq==4UL && !ctx->txn_cnt && !ctx->txn_step_due );
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_LOCAL_TXN_CNT; i++ ) FD_TEST( ctx->metrics.local_txn[ i ]==( i==1UL || i==2UL ) );
  ulong frag_sz = x_txn( 5UL );
  x_pub( 0UL, x_frag, frag_sz, 0UL );
  FD_TEST( x_poll( 0UL ) && ctx->txn_cnt==1UL && ctx->txn_rx_sz==frag_sz );
  fd_txn_m_t const *      x_txnm = (fd_txn_m_t const *)x_frag;
  fd_yucacl_txn_t const * head   = &ctx->txn_queue[ ctx->txn_head ];
  FD_TEST( head->sz==x_txnm->payload_sz && head->source==FD_TXN_M_TPU_SOURCE_QUIC );
  FD_TEST( fd_memeq( ctx->txn_data+head->off%FD_YUCACL_TXN_QUEUE_BYTES, fd_txn_m_payload_const( x_txnm ), x_txnm->payload_sz ) );

  /* The step that sends them is due once the burst is read (the link
     drained) or a whole message waits, not at each frag */
  FD_TEST( ctx->txn_step_due && fd_yucacl_txn_step_due( ctx ) );
  x_pub( 0UL, x_frag, x_txn( 6UL ), 0UL );
  x_pub( 0UL, x_frag, x_txn( 7UL ), 1UL );
  FD_TEST( !fd_yucacl_txn_step_due( ctx ) );
  FD_TEST( x_poll( 0UL ) && !fd_yucacl_txn_step_due( ctx ) );
  FD_TEST( !x_poll( 0UL ) && fd_yucacl_txn_step_due( ctx ) ); /* the skipped frag drained it */
  for( ulong id=8UL; id<8UL+FD_YUCACL_TXN_PER_MSG-1UL; id++ ) x_pub( 0UL, x_frag, x_txn( id ), 0UL );
  for( ulong k=0UL; k<FD_YUCACL_TXN_PER_MSG-3UL; k++ ) FD_TEST( x_poll( 0UL ) );
  FD_TEST( ctx->txn_cnt==FD_YUCACL_TXN_PER_MSG-1UL && !fd_yucacl_txn_step_due( ctx ) );
  FD_TEST( x_poll( 0UL ) && ctx->txn_cnt==FD_YUCACL_TXN_PER_MSG && fd_yucacl_txn_step_due( ctx ) );
  ctx->next_step_deadline = LONG_MAX;
  ctx->restep_mask        = 0UL;
  ctx->result_step_due    = 0;
  FD_TEST( t_step() && !ctx->txn_step_due && !fd_yucacl_txn_step_due( ctx ) );
  ctx->next_step_deadline = LONG_MAX;
  ctx->restep_mask        = 0UL;
  FD_TEST( !t_step() );

  /* The last slot of the window ends: its end is a deadline of the
     step, which drops what still waits, counted, and from then on
     nothing is read */
  ctx->active_idx = 0UL; /* the steps found none active (no session to drive) and dropped what waited */
  FD_TEST( !ctx->txn_cnt && !LOCAL( WINDOW_ENDED ) && fd_yucacl_txn_deadline( ctx )==LONG_MAX );
  fd_yucacl_txn_window( ctx, 403UL, fd_yucacl_now( ctx )+(long)10e9, 1 );
  x_pub( 0UL, x_frag, x_txn( 40UL ), 0UL );
  x_pub( 0UL, x_frag, x_txn( 41UL ), 0UL );
  FD_TEST( x_poll( 0UL ) && x_poll( 0UL ) && ctx->txn_cnt==2UL );
  fd_yucacl_txn_window( ctx, 403UL, fd_yucacl_now( ctx )-1L, 1 ); /* a later state of the slot: its end passed */
  ctx->next_step_deadline = fd_yucacl_txn_deadline( ctx );
  t_step();
  FD_TEST( !ctx->txn_cnt && LOCAL( WINDOW_ENDED )==2UL && fd_yucacl_txn_deadline( ctx )==LONG_MAX );
  ctx->active_idx = 0UL;
  ulong txn_seq = ctx->txn_in_seq;
  x_pub( 0UL, x_frag, x_txn( 50UL ), 0UL );
  FD_TEST( !x_poll( 0UL ) && ctx->txn_in_seq==txn_seq+1UL && !ctx->txn_cnt && LOCAL( WINDOW_ENDED )==2UL );
  ctx->next_step_deadline = LONG_MAX;
  ctx->restep_mask        = 0UL;

  /* pack's counts of a leader slot: a slot the tile has no leader state
     of gets no report */
  fd_yucacl_slot_t x_slot = { .slot = 77UL, .owned = 1 };
  x_pub( 1UL, &x_slot, sizeof(fd_yucacl_slot_t), 0UL );
  FD_TEST( x_poll( 1UL ) && ctx->slot_rx.slot==77UL && !ctx->report_cnt );
  FD_TEST( ctx->metrics.slot_report[ FD_METRICS_ENUM_YUCACL_SLOT_REPORT_V_NOT_OWNED_IDX ]==1UL );

  /* replay's messages: only the next leader one is read, and one
     naming the next leader slot at most FD_YUCACL_FWD_LEAD_SLOTS ahead
     opens the window early while the builder holds the block (not
     while it gives it back); a transaction then is queued for the
     builder */
  ctx->leader_state.slot = 403UL;
  FD_TEST( fd_yucacl_status_query( ctx->status )==(FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING) );
  fd_replay_next_leader_t nl = { .slot = 402UL, .next_leader_slot = 404UL };
  x_pub( 2UL, &nl, sizeof(nl), REPLAY_SIG_SLOT_COMPLETED );
  FD_TEST( !x_poll( 2UL ) && !ctx->txn_window_end );
  x_pub( 2UL, &nl, sizeof(nl), REPLAY_SIG_NEXT_LEADER );
  FD_TEST( x_poll( 2UL ) && ctx->next_leader_reset_slot==402UL && ctx->next_leader_slot==404UL && !ctx->txn_window_end );
  fd_fseq_update( ctx->status, FD_YUCACL_STATUS_OVERRIDE_ACTIVE );
  nl.slot = 404UL-FD_YUCACL_FWD_LEAD_SLOTS-1UL;
  x_pub( 2UL, &nl, sizeof(nl), REPLAY_SIG_NEXT_LEADER );
  FD_TEST( x_poll( 2UL ) && !ctx->txn_window_end ); /* 21 slots ahead */
  nl.slot = 404UL-FD_YUCACL_FWD_LEAD_SLOTS;
  long early_ns = (long)( FD_YUCACL_FWD_LEAD_SLOTS+1UL )*FD_YUCACL_TXN_EARLY_SLOT_NS;
  x_pub( 2UL, &nl, sizeof(nl), REPLAY_SIG_NEXT_LEADER );
  long t_nl = fd_yucacl_now( ctx );
  FD_TEST( x_poll( 2UL ) );
  FD_TEST( ctx->txn_window_end>=t_nl+early_ns && ctx->txn_window_end<=fd_yucacl_now( ctx )+early_ns );
  FD_TEST( ctx->next_step_deadline<=ctx->txn_window_end );
  x_pub( 0UL, x_frag, x_txn( 60UL ), 0UL );
  FD_TEST( x_poll( 0UL ) && ctx->txn_cnt==1UL );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
