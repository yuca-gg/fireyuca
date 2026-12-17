/* The yucacl part of the pack tile.  Included once by fd_pack_tile.c
   after fd_pack_ctx_t and update_metric_state; the fields are in
   fd_pack_tile_yucacl.h.  remove_ib is defined right after this file.

   It does two things.  It publishes the leader state of the slot pack
   packs on pack_yucacl.  And while the yucacl tile's active builder
   builds the block (OVERRIDE_ACTIVE in the status word), it runs pack in
   client mode.  A slot is packed in the mode it opened in: a takeover
   while pack packs a slot of its own waits for that slot to end
   (YucaclTakeoverDeferred), a hand-back takes effect at once.  In client
   mode:

   - The builder's batches arrive from resolv:0, in order, and go into
     pack as bundles (fd_pack_yucacl.h), tracked here
     (pack_yucacl_work_t) until they land.  Pack schedules only them,
     in their order, an atomic one whole or not at all, every
     idle execle taking the head; the tip crank stays local.
     None runs before a batch that came before it and shares an account
     with it that either writes ran or was answered, the answer
     published: the builder ran them in that order.  One that shares
     none with the batches before it runs ahead of a head that waits
     for an account in use (pack_tile_yucacl_overtake), the block being
     the same either way.  A head that does not fit the
     block holds every batch while cost in flight could make room, then
     is answered with the cost error (pack_tile_yucacl_schedule_done).
   - The validator's own transactions wait in pack unscheduled (gossip
     advertises the builder's TPU) for a slot pack packs itself.  The Block Engine's bundles, which the
     bundle tile also tees to the builder, are deleted when the builder
     takes the block (as in jito-solana), and those that come while it
     builds are kept in pack, unscheduled, behind its batches
     (fd_pack_set_yucacl_owned): if the block comes back during the
     slot, pack schedules them as stock.  One the builder already landed
     fails at execution as already processed.
   - Each batch gets one result: pack answers what never reaches an
     execle tile (refused, evicted, the slot over, a member failed
     upstream) on pack_yucacl, execle and motor the rest.
   - When the builder stops building, the yucacl tile asks pack (the
     ownership generation) to retire the builder's pending batches: they
     are dropped unanswered, the scheduled ones still land and are
     answered, and only then is the block given back.
   - A slot the builder owns with no batch for it PACK_YUCACL_RECLAIM_NS
     after it opened is taken back by pack with the rest of its leader
     window (pack_tile_yucacl_reclaim).

   Without the yucacl tile (yucacl_status NULL) none of this runs. */

/* pack_tile_yucacl_publish_leader_state publishes the leader state of
   the slot pack is packing on pack_yucacl, at now_ticks: at once on a
   new slot, otherwise at most every PACK_YUCACL_LEADER_STATE_INTERVAL_NS
   and only when it changed (latest value wins, the yucacl tile keeps
   only the last).  Does nothing while not leader or without the yucacl
   tile. */

static inline void
pack_tile_yucacl_publish_leader_state( fd_pack_ctx_t *     ctx,
                                       fd_stem_context_t * stem,
                                       long                now_ticks ) {
  if( FD_UNLIKELY( ctx->leader_slot==ULONG_MAX || ctx->yucacl_out.out_idx==ULONG_MAX ) ) return;

  if( FD_LIKELY( ctx->leader_slot==ctx->yucacl_last_leader_state.slot &&
                 now_ticks<ctx->yucacl_leader_state_next_ticks ) ) return;

  long interval_ticks = (long)( (double)PACK_YUCACL_LEADER_STATE_INTERVAL_NS*ctx->clock->epoch->w )+1L;
  ctx->yucacl_leader_state_next_ticks = fd_long_sat_add( now_ticks, interval_ticks );

  fd_became_leader_t const * bl = ctx->_became_leader;
  fd_yucacl_leader_state_t state = {
    .slot                     = ctx->leader_slot,
    .slot_end_ns              = ctx->slot_end_ns,
    .slot_cu_budget_remaining = (uint)fd_ulong_min( fd_ulong_sat_sub( ctx->limits.slot_max_cost, fd_pack_current_block_cost( ctx->pack ) ), UINT_MAX ),
    .has_parent               = (uchar)!!bl->has_parent,
    .owned                    = (uchar)!!ctx->yucacl_override,
    .ownership_gen            = ctx->yucacl_ownership_gen,
    .parent_slot              = bl->has_parent ? bl->parent_slot : 0UL
  };
  if( bl->has_parent ) fd_memcpy( state.parent_block_id, bl->parent_block_id, 32UL );

  if( FD_LIKELY( fd_yucacl_leader_state_eq( &state, &ctx->yucacl_last_leader_state ) ) ) return;
  ctx->yucacl_last_leader_state = state;

  *(fd_yucacl_leader_state_t *)fd_chunk_to_laddr( ctx->yucacl_out.mem, ctx->yucacl_out.chunk ) = state;
  fd_stem_publish( stem, ctx->yucacl_out.out_idx, FD_YUCACL_PACK_SIG_LEADER_STATE, ctx->yucacl_out.chunk, sizeof(fd_yucacl_leader_state_t), 0UL, 0UL, fd_frag_meta_ts_comp( now_ticks ) );
  ctx->yucacl_out.chunk = fd_dcache_compact_next( ctx->yucacl_out.chunk, sizeof(fd_yucacl_leader_state_t), ctx->yucacl_out.chunk0, ctx->yucacl_out.wmark );
}

static inline void remove_ib( fd_pack_ctx_t * ctx );

static inline long
pack_tile_yucacl_now_ns( fd_pack_ctx_t const * ctx ) {
  return fd_clock_tile_tickcount_to_wallclock( ctx->clock, fd_tickcount() );
}

#define PACK_YUCACL_WAIT( v ) FD_METRICS_ENUM_YUCACL_BATCH_WAIT_V_##v##_IDX

/* pack_tile_yucacl_us: ns in microseconds, saturated */

static inline ushort
pack_tile_yucacl_us( ulong ns ) {
  return (ushort)fd_ulong_min( ns/1000UL, USHORT_MAX );
}

/* pack_tile_yucacl_first_outcome samples the first outcome in pack
   (dropped, for any reason) of a batch pack never tracked, its message
   having arrived at rx_ns (0 if unknown): all of its wait is the
   pipeline's.  pack_tile_yucacl_work_outcome samples that of a tracked
   batch, work_idx (scheduled, or dropped), split at its insert into
   the pipeline, its queueing behind earlier batches, and its time at
   the head by what it waited on (pack_tile_yucacl_head_wait).  The
   parts add up to the YucaclRxToFirstOutcomeNanos sample, as long as
   the yucacl tile's clock is not ahead of pack's by more than the
   pipeline (a part under 0 counts 0).  Both return the sample in
   microseconds, saturated, for the result's queue_us (fd_yucacl.h), 0
   if unknown.  pack_tile_yucacl_work_outcome also sets *not_ready_us
   and *head_us to the result's parts of that name: the batch's time at
   the head by what it waited on, 0 for a batch never timed there. */

static inline ushort
pack_tile_yucacl_first_outcome( fd_pack_ctx_t * ctx,
                                long            rx_ns ) {
  if( FD_UNLIKELY( rx_ns<=0L ) ) return 0;
  ulong wait = (ulong)fd_long_max( pack_tile_yucacl_now_ns( ctx )-rx_ns, 0L );
  fd_histf_sample( ctx->yucacl_rx_to_first_outcome, wait );
  ctx->yucacl_wait_ns[ PACK_YUCACL_WAIT( PIPELINE ) ] += wait;
  return pack_tile_yucacl_us( wait );
}

static inline ushort
pack_tile_yucacl_work_outcome( fd_pack_ctx_t * ctx,
                               ulong           work_idx,
                               ushort *        not_ready_us,
                               ushort *        head_us ) {
  pack_yucacl_work_t const * work = &ctx->yucacl_work[ work_idx ];
  int head = work_idx==ctx->yucacl_head_idx;
  if( head ) ctx->yucacl_head_idx = ULONG_MAX;
  *not_ready_us = 0;
  *head_us      = 0;
  if( FD_UNLIKELY( work->rx_ns<=0L ) ) return 0;
  long  now_ns = pack_tile_yucacl_now_ns( ctx );
  ulong total  = (ulong)fd_long_max( now_ns-work->rx_ns, 0L );
  fd_histf_sample( ctx->yucacl_rx_to_first_outcome, total );
  ulong * wait = ctx->yucacl_wait_ns;
  wait[ PACK_YUCACL_WAIT( PIPELINE ) ] += (ulong)fd_long_max( work->insert_ns-work->rx_ns, 0L );
  if( FD_UNLIKELY( head ) ) {
    wait[ PACK_YUCACL_WAIT( QUEUED ) ] += (ulong)fd_long_max( ctx->yucacl_head_ns-work->insert_ns, 0L );
    ctx->yucacl_head_acc[ ctx->yucacl_head_state ] += (ulong)fd_long_max( now_ns-ctx->yucacl_head_state_ns, 0L );
    for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_BATCH_WAIT_CNT; i++ ) wait[ i ] += ctx->yucacl_head_acc[ i ];
    *not_ready_us = pack_tile_yucacl_us( ctx->yucacl_head_acc[ PACK_YUCACL_WAIT( NOT_READY ) ]+ctx->yucacl_head_acc[ PACK_YUCACL_WAIT( EXECLE_BUSY  ) ] );
    *head_us      = pack_tile_yucacl_us( ctx->yucacl_head_acc[ PACK_YUCACL_WAIT( CONFLICT  ) ]+ctx->yucacl_head_acc[ PACK_YUCACL_WAIT( DOES_NOT_FIT ) ] );
  } else {
    wait[ PACK_YUCACL_WAIT( QUEUED ) ] += (ulong)fd_long_max( now_ns-work->insert_ns, 0L );
  }
  return pack_tile_yucacl_us( total );
}

static inline ulong
pack_tile_yucacl_pending_cnt( fd_pack_ctx_t const * ctx ) {
  return ctx->yucacl_work_cnt-ctx->yucacl_scheduled_cnt;
}

/* pack_tile_yucacl_head_wait: in client mode, the batch at the head of
   the pending ones waits on state (a PACK_YUCACL_WAIT), as the credit
   just found.  Its time since the last change goes to the state it was
   in; a batch first seen at the head starts timing from now (its time
   before is QUEUED).  Returns 1 if state is new for the head. */

static inline int
pack_tile_yucacl_head_wait( fd_pack_ctx_t * ctx,
                            int             state ) {
  if( FD_UNLIKELY( !pack_tile_yucacl_pending_cnt( ctx ) ) ) return 0;
  ulong head = pack_yucacl_work_dlist_idx_peek_head( ctx->yucacl_pending, ctx->yucacl_work );
  if( FD_LIKELY( head==ctx->yucacl_head_idx && state==ctx->yucacl_head_state ) ) return 0;
  long now_ns = pack_tile_yucacl_now_ns( ctx );
  if( head!=ctx->yucacl_head_idx ) {
    ctx->yucacl_head_idx = head;
    ctx->yucacl_head_ns  = now_ns;
    memset( ctx->yucacl_head_acc, 0, sizeof(ctx->yucacl_head_acc) );
  } else {
    ctx->yucacl_head_acc[ ctx->yucacl_head_state ] += (ulong)fd_long_max( now_ns-ctx->yucacl_head_state_ns, 0L );
  }
  ctx->yucacl_head_state    = state;
  ctx->yucacl_head_state_ns = now_ns;
  return 1;
}

/* pack_tile_yucacl_head_busy: no execle is idle for the head.  A head
   that waits on a conflict still does: the work it conflicts with is
   in flight until an execle is idle again, and a batch that ran ahead
   of it took the last one. */

static inline void
pack_tile_yucacl_head_busy( fd_pack_ctx_t * ctx ) {
  if( FD_UNLIKELY( !pack_tile_yucacl_pending_cnt( ctx ) ) ) return;
  ulong head = pack_yucacl_work_dlist_idx_peek_head( ctx->yucacl_pending, ctx->yucacl_work );
  if( head==ctx->yucacl_head_idx && ctx->yucacl_head_state==PACK_YUCACL_WAIT( CONFLICT ) ) return;
  pack_tile_yucacl_head_wait( ctx, PACK_YUCACL_WAIT( EXECLE_BUSY ) );
}

static inline int
pack_tile_yucacl_override_active( fd_pack_ctx_t const * ctx ) {
  return !!ctx->yucacl_status && !!( fd_yucacl_status_query( ctx->yucacl_status ) & FD_YUCACL_STATUS_OVERRIDE_ACTIVE );
}

/* pack_tile_yucacl_enqueue_result queues res for pack_yucacl, drained
   by after_credit (pack_tile_yucacl_after_credit_begin).  A full queue
   drops it, counted. */

static inline void
pack_tile_yucacl_enqueue_result( fd_pack_ctx_t *            ctx,
                                 fd_yucacl_result_t const * res ) {
  ulong cap = 2UL*ctx->yucacl_work_max;
  if( FD_UNLIKELY( ctx->yucacl_result_cnt>=cap ) ) {
    FD_LOG_WARNING(( "dropping the result of Yuca batch %u (slot %lu): pack's result queue is full", res->seq_id, res->slot ));
    ctx->yucacl_result_dropped++;
    return;
  }
  ulong idx = ctx->yucacl_result_head+ctx->yucacl_result_cnt; /* both below cap: wraps at most once */
  if( FD_UNLIKELY( idx>=cap ) ) idx -= cap;
  ctx->yucacl_result[ idx ] = *res;
  ctx->yucacl_result_cnt++;
}

/* pack_tile_yucacl_drain_results publishes up to max queued results,
   within pack's credit on pack_yucacl (PACK_YUCACL_RESULT_CREDIT_RESERVE),
   and returns how many.  The yucacl tile publishes its fseq at its
   housekeeping, so the credit errs low. */

static inline ulong
pack_tile_yucacl_drain_results( fd_pack_ctx_t *     ctx,
                                fd_stem_context_t * stem,
                                ulong               max ) {
  ulong cnt = fd_ulong_min( max, ctx->yucacl_result_cnt );
  if( FD_LIKELY( !cnt ) ) return 0UL;
  ulong out_idx = ctx->yucacl_out.out_idx;
  ulong cons    = fd_fseq_query( ctx->yucacl_out_cons );
  cons = fd_ulong_if( cons==ULONG_MAX, 0UL, cons ); /* the fseq boot value */
  long credit = (long)stem->depths[ out_idx ] - (long)PACK_YUCACL_RESULT_CREDIT_RESERVE - fd_seq_diff( stem->seqs[ out_idx ], cons );
  cnt = fd_ulong_min( cnt, (ulong)fd_long_max( credit, 0L ) );
  for( ulong i=0UL; i<cnt; i++ ) {
    ctx->yucacl_result[ ctx->yucacl_result_head ].ord = ctx->yucacl_ord++;
    fd_yucacl_result_publish( stem, out_idx, ctx->yucacl_out.mem, &ctx->yucacl_out.chunk, ctx->yucacl_out.chunk0,
                              ctx->yucacl_out.wmark, &ctx->yucacl_result[ ctx->yucacl_result_head ] );
    ctx->yucacl_result_head++;
    if( FD_UNLIKELY( ctx->yucacl_result_head>=2UL*ctx->yucacl_work_max ) ) ctx->yucacl_result_head = 0UL;
  }
  ctx->yucacl_result_cnt -= cnt;
  return cnt;
}

/* pack_tile_yucacl_target_expired: a batch for a slot that is over (or
   ULONG_MAX).  A later slot is not over: it waits for its slot. */

static inline int
pack_tile_yucacl_target_expired( fd_pack_ctx_t const * ctx,
                                 ulong                 max_schedule_slot ) {
  if( FD_UNLIKELY( max_schedule_slot==ULONG_MAX || max_schedule_slot<ctx->yucacl_min_slot ) ) return 1;
  return ctx->leader_slot!=ULONG_MAX && max_schedule_slot<ctx->leader_slot;
}

/* pack_tile_yucacl_kept_past_slot_end: a batch for a later slot at most
   FD_YUCACL_HOLD_SLOTS_AHEAD ahead waits for it as the leader slot ends.  One for
   a slot further ahead is answered with the slot: kept, it would hold
   the queue (pack runs the batches in order) through every slot until
   its own. */

static inline int
pack_tile_yucacl_kept_past_slot_end( fd_pack_ctx_t const * ctx,
                                     ulong                 max_schedule_slot ) {
  return !pack_tile_yucacl_target_expired( ctx, max_schedule_slot ) &&
         max_schedule_slot<=fd_ulong_sat_add( ctx->leader_slot, FD_YUCACL_HOLD_SLOTS_AHEAD );
}

/* The work's signature index */

static inline void
pack_tile_yucacl_index_remove_one( fd_pack_ctx_t * ctx,
                                   ulong           work_idx,
                                   ulong           txn_idx ) {
  pack_yucacl_work_t * work = &ctx->yucacl_work[ work_idx ];
  if( FD_UNLIKELY( !(work->indexed_mask & (uchar)(1U<<txn_idx)) ) ) return;
  pack_yucacl_sig_map_idx_remove_fast( ctx->yucacl_sig_map, work_idx*FD_PACK_MAX_TXN_PER_BUNDLE + txn_idx, ctx->yucacl_sig_pool );
  work->indexed_mask &= (uchar)~(1U<<txn_idx);
}

static inline void
pack_tile_yucacl_index_insert_work( fd_pack_ctx_t * ctx,
                                    ulong           work_idx ) {
  pack_yucacl_work_t * work = &ctx->yucacl_work[ work_idx ];
  FD_TEST( !work->indexed_mask ); /* a work indexed twice would leave a stale map element */
  for( ulong txn_idx=0UL; txn_idx<work->txn_cnt; txn_idx++ ) {
    ulong ele_idx = work_idx*FD_PACK_MAX_TXN_PER_BUNDLE + txn_idx;
    pack_yucacl_sig_ele_t * ele = &ctx->yucacl_sig_pool[ ele_idx ];
    ele->key      = fd_ulong_load_8( work->sig[ txn_idx ] );
    ele->work_idx = (uint)work_idx;
    ele->txn_idx  = (uchar)txn_idx;
    pack_yucacl_sig_map_idx_insert( ctx->yucacl_sig_map, ele_idx, ctx->yucacl_sig_pool );
  }
  work->indexed_mask = (uchar)((1U<<work->txn_cnt)-1U);
}

static inline void
pack_tile_yucacl_index_remove_work( fd_pack_ctx_t * ctx,
                                    ulong           work_idx ) {
  pack_yucacl_work_t const * work = &ctx->yucacl_work[ work_idx ];
  for( ulong j=0UL; j<work->txn_cnt; j++ ) pack_tile_yucacl_index_remove_one( ctx, work_idx, j );
}

/* pack_tile_yucacl_work_remove forgets work idx */

static inline void
pack_tile_yucacl_work_remove( fd_pack_ctx_t * ctx,
                              ulong           idx ) {
  pack_yucacl_work_t * work = &ctx->yucacl_work[ idx ];
  if( FD_UNLIKELY( idx==ctx->yucacl_head_idx ) ) ctx->yucacl_head_idx = ULONG_MAX; /* replaced by a resend */
  pack_tile_yucacl_index_remove_work( ctx, idx );
  if( work->scheduled ) {
    pack_yucacl_work_dlist_idx_remove( ctx->yucacl_scheduled, idx, ctx->yucacl_work );
    ctx->yucacl_scheduled_cnt--;
  } else {
    pack_yucacl_work_dlist_idx_remove( ctx->yucacl_pending, idx, ctx->yucacl_work );
  }
  pack_yucacl_work_pool_idx_release( ctx->yucacl_work, idx );
  ctx->yucacl_work_cnt--;
}

/* pack_tile_yucacl_work_key: a batch's identity, scheduler_gen<<32|seq_id */

static inline ulong
pack_tile_yucacl_work_key( pack_yucacl_work_t const * work ) {
  return ((ulong)work->scheduler_gen<<32) | (ulong)work->seq_id;
}

static inline pack_yucacl_work_t *
pack_tile_yucacl_work_mark_scheduled( fd_pack_ctx_t * ctx,
                                      ulong           idx ) {
  pack_yucacl_work_t * work = &ctx->yucacl_work[ idx ];
  FD_TEST( !work->scheduled );
  pack_yucacl_work_dlist_idx_remove   ( ctx->yucacl_pending,   idx, ctx->yucacl_work );
  pack_yucacl_work_dlist_idx_push_tail( ctx->yucacl_scheduled, idx, ctx->yucacl_work );
  work->scheduled = 1;
  ctx->yucacl_scheduled_cnt++;
  return work;
}

/* pack_tile_yucacl_work_find finds sig among the scheduled or the
   pending batches: any member's with matched_idx (which receives the
   member's index), the first member's without.  Returns ULONG_MAX if
   none. */

static inline ulong
pack_tile_yucacl_work_find( fd_pack_ctx_t const * ctx,
                            void const *          sig,
                            int                   scheduled,
                            uchar *               matched_idx ) {
  ulong key = fd_ulong_load_8( sig );
  for( ulong ele_idx = pack_yucacl_sig_map_idx_query_const( ctx->yucacl_sig_map, &key, ULONG_MAX, ctx->yucacl_sig_pool );
       ele_idx!=ULONG_MAX;
       ele_idx = pack_yucacl_sig_map_idx_next_const( ele_idx, ULONG_MAX, ctx->yucacl_sig_pool ) ) {
    pack_yucacl_sig_ele_t const * ele = &ctx->yucacl_sig_pool[ ele_idx ];
    if( !matched_idx && ele->txn_idx ) continue;
    pack_yucacl_work_t const * work = &ctx->yucacl_work[ ele->work_idx ];
    if( FD_UNLIKELY( work->scheduled!=!!scheduled ) ) continue;
    if( FD_UNLIKELY( memcmp( work->sig[ ele->txn_idx ], sig, sizeof(fd_ed25519_sig_t) ) ) ) continue;
    if( matched_idx ) *matched_idx = ele->txn_idx;
    return ele->work_idx;
  }
  return ULONG_MAX;
}

/* pack_tile_yucacl_append_work starts tracking a batch pack took.
   Returns 0 if there is no room (nor for its result). */

static inline int
pack_tile_yucacl_append_work( fd_pack_ctx_t * ctx,
                              void const *    sigs,
                              uint            seq_id,
                              ushort          scheduler_gen,
                              ulong           max_schedule_slot,
                              uchar           txn_cnt,
                              long            rx_ns ) {
  if( FD_UNLIKELY( ctx->yucacl_work_cnt>=ctx->yucacl_work_max ) ) return 0;
  if( FD_UNLIKELY( ctx->yucacl_result_cnt+pack_tile_yucacl_pending_cnt( ctx )+1UL>=2UL*ctx->yucacl_work_max ) ) return 0;

  ulong work_idx = pack_yucacl_work_pool_idx_acquire( ctx->yucacl_work );
  ctx->yucacl_work_cnt++;
  pack_yucacl_work_t * work = &ctx->yucacl_work[ work_idx ];
  work->max_schedule_slot = max_schedule_slot;
  work->rx_ns             = rx_ns;
  work->insert_ns         = pack_tile_yucacl_now_ns( ctx );
  work->seq_id            = seq_id;
  work->scheduler_gen     = scheduler_gen;
  work->txn_cnt           = txn_cnt;
  work->saw_unlanded      = 0;
  work->scheduled         = 0;
  fd_memcpy( work->sig, sigs, (ulong)txn_cnt*sizeof(fd_ed25519_sig_t) );
  pack_yucacl_work_dlist_idx_push_tail( ctx->yucacl_pending, work_idx, ctx->yucacl_work );
  pack_tile_yucacl_index_insert_work( ctx, work_idx );
  return 1;
}

/* pack_tile_yucacl_retire_pending_by_sig answers ALREADY_PROCESSED every
   pending batch with a member of signature sig, which executed
   elsewhere (pack deleted it). */

static inline void
pack_tile_yucacl_retire_pending_by_sig( fd_pack_ctx_t * ctx,
                                        uchar const     sig[ static 64 ] ) {
  if( FD_LIKELY( !pack_tile_yucacl_pending_cnt( ctx ) ) ) return;
  for(;;) {
    uchar matched_idx = UCHAR_MAX;
    ulong work_idx = pack_tile_yucacl_work_find( ctx, sig, 0, &matched_idx );
    if( FD_LIKELY( work_idx==ULONG_MAX ) ) break;
    pack_yucacl_work_t const * work = &ctx->yucacl_work[ work_idx ];
    fd_yucacl_result_t res = fd_yucacl_result_base( work->seq_id, work->scheduler_gen, work->max_schedule_slot, work->txn_cnt );
    res.queue_us = pack_tile_yucacl_work_outcome( ctx, work_idx, &res.not_ready_us, &res.head_us );
    pack_tile_yucacl_work_remove( ctx, work_idx );
    /* the rest of the batch goes too */
    fd_yucacl_result_mark_not_committed_txn_error( &res, matched_idx, yuca_types_TransactionErrorReason_ALREADY_PROCESSED );
    fd_yucacl_result_mark_sanitize_success_all( &res );
    ctx->yucacl_dropped[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_ALREADY_PROCESSED_IDX ]++;
    pack_tile_yucacl_enqueue_result( ctx, &res );
  }
}

/* Modes of pack_tile_yucacl_evict_pending: the batches whose slot is
   over (MISSED, or SLOT_END as a leader slot ends: those for it go, one
   for a later slot is kept for it, pack_tile_yucacl_kept_past_slot_end),
   or those pack no longer holds */

#define PACK_YUCACL_EVICT_MISSED       (0)
#define PACK_YUCACL_EVICT_SLOT_END     (1)
#define PACK_YUCACL_EVICT_PACK_EVICTED (2)

static void
pack_tile_yucacl_evict_pending( fd_pack_ctx_t * ctx,
                                int             mode ) {
  int by_pack = mode==PACK_YUCACL_EVICT_PACK_EVICTED;
  for( ulong src = pack_yucacl_work_dlist_iter_fwd_init( ctx->yucacl_pending, ctx->yucacl_work );
       !pack_yucacl_work_dlist_iter_done( src, ctx->yucacl_pending, ctx->yucacl_work ); ) {
    pack_yucacl_work_t const * work = &ctx->yucacl_work[ src ];
    ulong next = pack_yucacl_work_dlist_iter_fwd_next( src, ctx->yucacl_pending, ctx->yucacl_work );
    int keep = by_pack ? fd_pack_contains_yucacl_bundle( ctx->pack, (fd_ed25519_sig_t const *)(void const *)work->sig[ 0 ],
                                                         work->seq_id, work->scheduler_gen, 1 )
             : mode==PACK_YUCACL_EVICT_SLOT_END ? pack_tile_yucacl_kept_past_slot_end( ctx, work->max_schedule_slot )
             : !pack_tile_yucacl_target_expired( ctx, work->max_schedule_slot );
    if( FD_LIKELY( keep ) ) {
      if( FD_UNLIKELY( mode==PACK_YUCACL_EVICT_SLOT_END ) ) ctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_KEPT_PAST_SLOT_END_IDX ]++;
      src = next;
      continue;
    }

    /* Delete it from pack at once; its result waits in the queue */
    fd_yucacl_result_t res = fd_yucacl_result_base( work->seq_id, work->scheduler_gen, work->max_schedule_slot, work->txn_cnt );
    res.queue_us = pack_tile_yucacl_work_outcome( ctx, src, &res.not_ready_us, &res.head_us );
    if( by_pack ) {
      /* Pack dropped it to make room: as an insert that lost on priority */
      res.scheduling_error = yuca_types_SchedulingError_CONTAINER_FULL;
      ctx->yucacl_dropped[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_EVICTED_BY_PACK_IDX ]++;
    } else {
      ulong deleted = fd_pack_delete_yucacl_bundle( ctx->pack, (fd_ed25519_sig_t const *)(void const *)work->sig[ 0 ], work->seq_id, work->scheduler_gen );
      FD_MCNT_INC( PACK, TXN_EVICTED, deleted );
      res.scheduling_error = yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT;
      ctx->yucacl_dropped[ mode==PACK_YUCACL_EVICT_SLOT_END ? FD_METRICS_ENUM_YUCACL_PACK_DROP_V_UNSCHEDULED_IDX
                                                            : FD_METRICS_ENUM_YUCACL_PACK_DROP_V_OUTSIDE_SLOT_IDX ]++;
    }
    pack_tile_yucacl_work_remove( ctx, src );
    src = next;
    pack_tile_yucacl_enqueue_result( ctx, &res );
  }
}

/* pack_tile_yucacl_maybe_reconcile checks the pending batches again when
   pack evicted a bundle since the last check (it does not say which).
   Expiry never removes a batch (expires_at ULONG_MAX). */

static inline void
pack_tile_yucacl_maybe_reconcile( fd_pack_ctx_t * ctx ) {
  if( FD_LIKELY( !ctx->yucacl_status ) ) return;
  ulong evicted_cnt = fd_pack_bundle_evicted_cnt( ctx->pack );
  if( FD_UNLIKELY( evicted_cnt!=ctx->yucacl_evicted_cnt ) ) {
    ctx->yucacl_evicted_cnt = evicted_cnt;
    if( FD_UNLIKELY( pack_tile_yucacl_pending_cnt( ctx ) ) ) pack_tile_yucacl_evict_pending( ctx, PACK_YUCACL_EVICT_PACK_EVICTED );
  }
}

/* pack_tile_yucacl_candidate_ready says whether candidate, the bundle
   pack would schedule next, may run now: 1 if so, 0 if it waits, -1 if
   its slot was over (then every batch of a slot that is over was
   evicted, and the caller looks again).  A Yuca initializer only in
   its own slot and generation.  A batch only in client mode, only in
   the slot it is for (a batch for a later slot waits for it), and only
   once every answer pack gave is published: the builder learns of an
   earlier batch's answer before any later batch runs. */

static inline int
pack_tile_yucacl_candidate_ready( fd_pack_ctx_t *    ctx,
                                  fd_txn_e_t const * candidate ) {
  if( FD_UNLIKELY( !candidate || ctx->leader_slot==ULONG_MAX || ctx->drain_execle ) ) return 0;
  fd_txn_p_t const * txnp = candidate->txnp;
  if( FD_UNLIKELY( txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE ) ) {
    if( FD_LIKELY( !ctx->yucacl_override ) ) return 1;
    return ctx->yucacl_ib_associated && ctx->yucacl_ib_slot==ctx->leader_slot &&
           ctx->yucacl_ib_ownership_gen==ctx->yucacl_ownership_gen &&
           ctx->leader_slot>=ctx->yucacl_min_slot &&
           !memcmp( fd_txn_get_signatures( TXN(txnp), txnp->payload ), ctx->crank->last_sig, sizeof(fd_ed25519_sig_t) );
  }
  if( FD_LIKELY( txnp->source_tpu!=FD_TXN_M_TPU_SOURCE_YUCA ) ) return 1;
  if( FD_UNLIKELY( !ctx->yucacl_override ) ) return 0;
  if( FD_UNLIKELY( ctx->yucacl_result_cnt ) ) return 0; /* the answers pack gave go out first */
  ulong idx = pack_tile_yucacl_work_find( ctx, fd_txn_get_signatures( TXN(txnp), txnp->payload ), 0, NULL );
  if( FD_UNLIKELY( idx==ULONG_MAX || candidate->yucacl.batch_idx ||
                   ctx->yucacl_work[ idx ].seq_id!=candidate->yucacl.seq_id ||
                   ctx->yucacl_work[ idx ].scheduler_gen!=candidate->yucacl.scheduler_gen ) ) {
    if( FD_UNLIKELY( !ctx->yucacl_identity_mismatch_cnt++ ) ) FD_LOG_WARNING(( "a Yuca batch in pack has no matching tracked batch" ));
    return 0;
  }
  ulong target = ctx->yucacl_work[ idx ].max_schedule_slot;
  if( FD_UNLIKELY( pack_tile_yucacl_target_expired( ctx, target ) ) ) {
    pack_tile_yucacl_evict_pending( ctx, PACK_YUCACL_EVICT_MISSED );
    return -1;
  }
  return target==ctx->leader_slot && ctx->leader_slot>=ctx->yucacl_min_slot;
}

/* pack_tile_yucacl_abandon_cur gives up the batch yucacl_cur was
   assembling.  When a new batch started before it was whole, it is
   answered (SANITIZE_ERROR at its first missing member).  At a slot end
   that does not keep it, only its identity and count stay: its
   remaining members decide its answer (OUTSIDE_LEADER_SLOT once all
   came). */

#define PACK_YUCACL_ABANDON_NEW_BATCH (0)
#define PACK_YUCACL_ABANDON_SLOT_END  (1)

static inline void
pack_tile_yucacl_abandon_cur( fd_pack_ctx_t * ctx,
                              int             reason ) {
  if( FD_UNLIKELY( !ctx->yucacl_cur->is_yucacl ||
                   ( !ctx->yucacl_cur->bundle && reason!=PACK_YUCACL_ABANDON_NEW_BATCH ) ) ) return;
  int new_batch = reason==PACK_YUCACL_ABANDON_NEW_BATCH;
  /* without its bundle, it was given up at its slot's end already */
  if( FD_LIKELY( ctx->yucacl_cur->bundle ) ) {
    ctx->yucacl_abandoned[ new_batch ? FD_METRICS_ENUM_YUCACL_ABANDON_V_NEW_BATCH_IDX : FD_METRICS_ENUM_YUCACL_ABANDON_V_SLOT_END_IDX ]++;
  }
  if( FD_LIKELY( new_batch ) ) {
    fd_yucacl_result_t res = fd_yucacl_result_deser_err( (uint)( ctx->yucacl_cur->id-1UL ), ctx->yucacl_cur->scheduler_gen,
                                                         ctx->yucacl_cur->max_schedule_slot, (uchar)ctx->yucacl_cur->txn_cnt,
                                                         (uchar)ctx->yucacl_cur->txn_received,
                                                         yuca_types_DeserializationErrorReason_SANITIZE_ERROR );
    ctx->yucacl_dropped[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_ABANDONED_IDX ]++;
    res.queue_us = pack_tile_yucacl_first_outcome( ctx, ctx->yucacl_cur->rx_ns );
    pack_tile_yucacl_enqueue_result( ctx, &res );
  }
  if( FD_LIKELY( ctx->yucacl_cur->bundle ) ) fd_pack_insert_bundle_cancel( ctx->pack, ctx->yucacl_cur->bundle, ctx->yucacl_cur->txn_cnt );
  ctx->yucacl_cur->bundle = NULL;
  ctx->yucacl_cur->is_yucacl  = !new_batch;
}

/* pack_tile_yucacl_sync_gen follows the ownership generation: once the
   yucacl tile asks for a new one, pack drops the batch it assembles of
   an older one, the queued Yuca initializer and every pending batch
   (unanswered: their builder no longer builds), then acknowledges.
   Scheduled batches still land and are answered.  Called before any
   Yuca frag is used and at the start of each credit, even while
   backpressured. */

static __attribute__((noinline)) void
pack_tile_yucacl_sync_gen_slow( fd_pack_ctx_t * ctx,
                                ulong           gen_state ) {
  ushort requested_gen = (ushort)(gen_state>>1);

  if( FD_UNLIKELY( requested_gen!=ctx->yucacl_ownership_gen ) ) {
    if( FD_UNLIKELY( ctx->yucacl_ib_associated && ctx->yucacl_ib_ownership_gen!=requested_gen ) ) {
      /* A queued initializer is not tracked as a batch.  One already
         scheduled is left alone. */
      if( FD_UNLIKELY( ctx->crank->ib_inserted &&
                       fd_pack_contains_initializer_bundle( ctx->pack, (fd_ed25519_sig_t const *)ctx->crank->last_sig, 1 ) ) ) remove_ib( ctx );
      ctx->yucacl_ib_associated = 0;
    }
    if( FD_UNLIKELY( ctx->yucacl_cur->is_yucacl && ctx->yucacl_cur->ownership_gen!=requested_gen ) ) {
      if( FD_LIKELY( ctx->yucacl_cur->bundle ) ) fd_pack_insert_bundle_cancel( ctx->pack, ctx->yucacl_cur->bundle, ctx->yucacl_cur->txn_cnt );
      ctx->yucacl_cur->bundle       = NULL;
      ctx->yucacl_cur->txn_received = 0UL;
      ctx->yucacl_cur->is_yucacl    = 0;
      ctx->is_bundle                = PACK_TILE_BUNDLE_KIND_NONE;
      ctx->cur_spot                 = NULL;
    }
    while( pack_tile_yucacl_pending_cnt( ctx ) ) {
      ulong work_idx = pack_yucacl_work_dlist_idx_peek_head( ctx->yucacl_pending, ctx->yucacl_work );
      pack_yucacl_work_t const * work = &ctx->yucacl_work[ work_idx ];
      ulong deleted = fd_pack_delete_yucacl_bundle( ctx->pack, (fd_ed25519_sig_t const *)(void const *)work->sig[ 0 ], work->seq_id, work->scheduler_gen );
      FD_MCNT_INC( PACK, TXN_EVICTED, deleted );
      ushort not_ready_us, head_us; /* dropped unanswered */
      pack_tile_yucacl_work_outcome( ctx, work_idx, &not_ready_us, &head_us );
      pack_tile_yucacl_work_remove( ctx, work_idx );
      ctx->yucacl_dropped[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_HANDBACK_IDX ]++;
    }
    memset( ctx->yucacl_batch_seen, 0, sizeof(ctx->yucacl_batch_seen) ); /* a retired builder's batches */
    ctx->yucacl_ownership_gen = requested_gen;
  }

  if( FD_UNLIKELY( gen_state & 1UL ) ) {
    FD_HW_MFENCE_ST();
    (void)FD_ATOMIC_CAS( ctx->yucacl_gen, gen_state, gen_state & ~1UL );
  }
}

static inline void
pack_tile_yucacl_sync_gen( fd_pack_ctx_t * ctx ) {
  if( FD_LIKELY( !ctx->yucacl_gen ) ) return;
  ulong gen_state = fd_fseq_query( ctx->yucacl_gen );
  if( FD_LIKELY( (ushort)(gen_state>>1)==ctx->yucacl_ownership_gen && !(gen_state & 1UL) ) ) return;
  pack_tile_yucacl_sync_gen_slow( ctx, gen_state );
}

/* pack_tile_yucacl_slot_open starts the leader slot's fd_yucacl_slot_t
   as the slot opens: the local transactions held and their sampled
   signatures count from here (those held while another validator led
   are no slot's).  pack_tile_yucacl_slot_close fills the rest as
   the slot ends: the batches' counts since the last slot closed (a
   slot's batches come from before it opens).  It is published at the
   next credit (pack_tile_yucacl_slot_publish); one still waiting then
   (a slot that opened and ended with no credit between) keeps its
   slot, and its counts go with the next. */

FD_STATIC_ASSERT( sizeof(((fd_yucacl_slot_t *)0)->local_held)==6UL*sizeof(ulong), yucacl_slot_local_held );
FD_STATIC_ASSERT( sizeof(((fd_yucacl_slot_t *)0)->batch        )==sizeof(((fd_pack_ctx_t *)0)->yucacl_batch        ), yucacl_slot_batch         );
FD_STATIC_ASSERT( sizeof(((fd_yucacl_slot_t *)0)->wait_ns      )==sizeof(((fd_pack_ctx_t *)0)->yucacl_wait_ns      ), yucacl_slot_wait_ns       );
FD_STATIC_ASSERT( sizeof(((fd_yucacl_slot_t *)0)->head_conflict)==sizeof(((fd_pack_ctx_t *)0)->yucacl_head_conflict), yucacl_slot_head_conflict );

/* pack_tile_yucacl_local_held_by_source sums YucaclLocalHeld over
   when the transactions came, by source */

static inline void
pack_tile_yucacl_local_held_by_source( fd_pack_ctx_t const * ctx,
                                       ulong                 out[ 6 ] ) {
  for( ulong i=0UL; i<6UL; i++ ) out[ i ] = ctx->yucacl_local_held[ 3UL*i ] + ctx->yucacl_local_held[ 3UL*i+1UL ] + ctx->yucacl_local_held[ 3UL*i+2UL ];
}

static inline void
pack_tile_yucacl_slot_open( fd_pack_ctx_t * ctx ) {
  if( FD_UNLIKELY( !ctx->yucacl_slot_out.mem ) ) return;
  pack_tile_yucacl_local_held_by_source( ctx, ctx->yucacl_slot_base->local_held );
  if( FD_LIKELY( !ctx->yucacl_slot_due ) ) ctx->yucacl_slot->sig_sampled = 0UL;
}

static inline void
pack_tile_yucacl_slot_close( fd_pack_ctx_t * ctx ) {
  if( FD_UNLIKELY( !ctx->yucacl_slot_out.mem || ctx->yucacl_slot_due ) ) return;
  fd_yucacl_slot_t * slot = ctx->yucacl_slot;
  fd_yucacl_slot_t * base = ctx->yucacl_slot_base;
# define DELTA( dst, cum ) do {                                  \
    for( ulong i=0UL; i<sizeof(slot->dst)/sizeof(ulong); i++ ) { \
      slot->dst[ i ] = (cum)[ i ]-base->dst[ i ];                \
      base->dst[ i ] = (cum)[ i ];                               \
    }                                                            \
  } while(0)
  ulong local_held[ 6 ];
  pack_tile_yucacl_local_held_by_source( ctx, local_held );
  DELTA( local_held,    local_held                );
  DELTA( batch,         ctx->yucacl_batch         );
  DELTA( wait_ns,       ctx->yucacl_wait_ns       );
  DELTA( head_conflict, ctx->yucacl_head_conflict );
# undef DELTA
  slot->slot                    = ctx->leader_slot;
  slot->owned                   = (uchar)!!ctx->yucacl_override;
  slot->held_outside_sampled    = 0UL;
  if( FD_LIKELY( ctx->yucacl_override ) ) {
    slot->held_outside_sampled = ctx->yucacl_held_outside_sampled;
    fd_memcpy( slot->held_outside_sig, ctx->yucacl_held_outside_sig, 64UL*fd_ulong_min( ctx->yucacl_held_outside_sampled, FD_YUCACL_SLOT_SIG_MAX ) );
    ctx->yucacl_held_outside_sampled = 0UL;
  }
  slot->first_schedule_delay_ns = ctx->yucacl_first_schedule_ns ? fd_long_max( ctx->yucacl_first_schedule_ns-ctx->yucacl_became_leader_ns, 0L ) : 0L;
  ctx->yucacl_slot_due          = 1;
}

/* pack_tile_yucacl_slot_publish publishes the fd_yucacl_slot_t of the
   leader slot that ended, if one waits.  yucacl_slot has no
   reliable consumer: it takes no credit. */

static inline void
pack_tile_yucacl_slot_publish( fd_pack_ctx_t *     ctx,
                               fd_stem_context_t * stem ) {
  if( FD_LIKELY( !ctx->yucacl_slot_due ) ) return;
  fd_pack_out_ctx_t * out = &ctx->yucacl_slot_out;
  *(fd_yucacl_slot_t *)fd_chunk_to_laddr( out->mem, out->chunk ) = *ctx->yucacl_slot;
  fd_stem_publish( stem, out->out_idx, 0UL, out->chunk, sizeof(fd_yucacl_slot_t), 0UL, 0UL, fd_frag_meta_ts_comp( fd_tickcount() ) );
  out->chunk = fd_dcache_compact_next( out->chunk, sizeof(fd_yucacl_slot_t), out->chunk0, out->wmark );
  ctx->yucacl_slot->sig_sampled = 0UL;
  ctx->yucacl_slot_due          = 0;
}

/* pack_tile_yucacl_end_slot is the yucacl part of ending a leader slot,
   while leader_slot is still the slot ending: its pending batches, and
   the one being assembled for it, will not run (OUTSIDE_LEADER_SLOT),
   and later arrivals for it neither.  A batch for a later slot, pending
   or being assembled, waits for that slot, if at most a leader window
   ahead (pack_tile_yucacl_kept_past_slot_end).  This holds however the
   slot ends (time, microblock limit, consensus reset, slot switch). */

static inline ulong
pack_tile_yucacl_first_event( long event_ns,
                              long slot_end_ns ) {
  if( !event_ns ) return FD_METRICS_ENUM_YUCACL_FIRST_EVENT_V_NONE_IDX;
  return event_ns<slot_end_ns ? FD_METRICS_ENUM_YUCACL_FIRST_EVENT_V_BEFORE_END_IDX : FD_METRICS_ENUM_YUCACL_FIRST_EVENT_V_AFTER_END_IDX;
}

static inline void
pack_tile_yucacl_end_slot( fd_pack_ctx_t * ctx ) {
  ctx->yucacl_last_finished_slot = ctx->leader_slot;
  if( FD_LIKELY( !ctx->yucacl_status ) ) return;
  ctx->yucacl_first_insert  [ pack_tile_yucacl_first_event( ctx->yucacl_first_insert_ns,   ctx->slot_end_ns ) ]++;
  ctx->yucacl_first_schedule[ pack_tile_yucacl_first_event( ctx->yucacl_first_schedule_ns, ctx->slot_end_ns ) ]++;
  ctx->yucacl_min_slot = fd_ulong_max( ctx->yucacl_min_slot, fd_ulong_sat_add( ctx->leader_slot, 1UL ) );
  pack_tile_yucacl_evict_pending( ctx, PACK_YUCACL_EVICT_SLOT_END );
  if( FD_UNLIKELY( !pack_tile_yucacl_kept_past_slot_end( ctx, ctx->yucacl_cur->max_schedule_slot ) ) ) {
    pack_tile_yucacl_abandon_cur( ctx, PACK_YUCACL_ABANDON_SLOT_END );
  }
  pack_tile_yucacl_slot_close( ctx );
}

/* pack_tile_yucacl_batch_seen: a batch of this generation came for
   the leader slot under way, before it opened or since.  Kept by slot,
   not as the highest slot seen: a batch for a later slot, or one far
   ahead, says nothing of this one. */

static inline int
pack_tile_yucacl_batch_seen( fd_pack_ctx_t const * ctx ) {
  return ctx->yucacl_batch_seen[ ctx->leader_slot%PACK_YUCACL_SEEN_CNT ]==ctx->leader_slot;
}

/* pack_tile_yucacl_set_mode flips pack to client mode (override 1) or
   stock: an initializer of the other mode is removed, and the pending
   Block Engine bundles when the builder takes the block */

static inline void
pack_tile_yucacl_set_mode( fd_pack_ctx_t * ctx,
                           int             override ) {
  remove_ib( ctx );
  if( override ) FD_MCNT_INC( PACK, TXN_EVICTED, fd_pack_delete_non_yucacl_bundles( ctx->pack ) );
  fd_pack_set_yucacl_owned( ctx->pack, override );
  ctx->yucacl_override = override;
}

/* pack_tile_yucacl_reclaim takes back the leader slot the builder
   owns, under way, and the rest of its leader window (the slots up to
   leader_slot|3: leader windows are FD_EPOCH_SLOTS_PER_ROTATION aligned
   slots): the builder sent nothing for it, so it will not fill the
   next ones either, and once pack packs this slot the builder's next
   one, built on its own, is lost anyway.  Every batch for those slots,
   pending, being assembled or to come, is answered
   OUTSIDE_LEADER_SLOT (yucacl_min_slot) and never runs.  The status
   word and the generation stay: the builder still holds the block for
   the windows after this one.  The caller flips pack to stock as a
   hand-back does, and the leader state goes out at once with owned 0,
   which the yucacl tile takes as the slot taken back. */

static inline void
pack_tile_yucacl_reclaim( fd_pack_ctx_t * ctx ) {
  ctx->yucacl_reclaim_until = ctx->leader_slot | (FD_EPOCH_SLOTS_PER_ROTATION-1UL);
  ctx->yucacl_min_slot      = fd_ulong_max( ctx->yucacl_min_slot, ctx->yucacl_reclaim_until+1UL );
  pack_tile_yucacl_evict_pending( ctx, PACK_YUCACL_EVICT_MISSED );
  ctx->yucacl_leader_state_next_ticks = 0L;
  ctx->yucacl_reclaim[ FD_METRICS_ENUM_YUCACL_RECLAIM_V_NO_BATCH_IDX ]++;
  FD_LOG_NOTICE(( "yucacl: no builder batch for slot %lu %ld ms after it opened: pack packs the slots up to %lu itself",
                  ctx->leader_slot, PACK_YUCACL_RECLAIM_NS/1000000L, ctx->yucacl_reclaim_until ));
}

/* pack_tile_yucacl_after_credit_begin: the start of each credit, the
   mode it schedules in seen once (an initializer of the other mode is
   removed when it flips, and the pending Block Engine bundles when the
   builder takes the block), and results published: one, or, while a
   batch waits behind them (no batch is ready while pack holds an
   answer, pack_tile_yucacl_candidate_ready), as many as the credit
   allows.  The builder
   takes the block only between leader slots: a slot pack opened with
   the block its own stays so to its end, counted once.  A slot the
   builder owns with no batch for it by PACK_YUCACL_RECLAIM_NS after it
   opened is taken back with the rest of its window
   (pack_tile_yucacl_reclaim): pack packs those slots stock, between
   them too, and the first slot past them opens in client mode
   (pack_tile_yucacl_became_leader).  Returns 1 in client mode. */

static inline int
pack_tile_yucacl_after_credit_begin( fd_pack_ctx_t *     ctx,
                                     fd_stem_context_t * stem,
                                     int *               charge_busy ) {
  pack_tile_yucacl_sync_gen( ctx );
  pack_tile_yucacl_slot_publish( ctx, stem );
  int override = pack_tile_yucacl_override_active( ctx );
  if( FD_UNLIKELY( override && ctx->yucacl_override && ctx->leader_slot!=ULONG_MAX &&
                   pack_tile_yucacl_now_ns( ctx )-ctx->yucacl_became_leader_ns>=PACK_YUCACL_RECLAIM_NS &&
                   !pack_tile_yucacl_batch_seen( ctx ) ) ) {
    pack_tile_yucacl_reclaim( ctx );
  }
  override &= !ctx->yucacl_reclaim_until; /* became_leader ends it past the window */
  if( FD_UNLIKELY( override && !ctx->yucacl_override && ctx->leader_slot!=ULONG_MAX ) ) {
    if( ctx->yucacl_deferred_slot!=ctx->leader_slot ) {
      ctx->yucacl_deferred_slot = ctx->leader_slot;
      ctx->yucacl_takeover_deferred++;
    }
    override = 0;
  }
  if( FD_UNLIKELY( override!=ctx->yucacl_override ) ) pack_tile_yucacl_set_mode( ctx, override );
  ulong drain_max = override && pack_tile_yucacl_pending_cnt( ctx ) ? ULONG_MAX : 1UL;
  if( FD_UNLIKELY( pack_tile_yucacl_drain_results( ctx, stem, drain_max ) ) ) *charge_busy = 1;
  return override;
}

/* pack_tile_yucacl_peek finds the candidate of the mode and whether it
   may run (see pack_tile_yucacl_candidate_ready, never -1 here). */

static inline int
pack_tile_yucacl_peek( fd_pack_ctx_t *     ctx,
                       int                 override,
                       fd_txn_e_t const ** candidate,
                       ulong *             bundle_hint ) {
  *candidate = fd_pack_peek_bundle_candidate( ctx->pack, override, bundle_hint );
  int ready = pack_tile_yucacl_candidate_ready( ctx, *candidate );
  if( FD_UNLIKELY( ready<0 ) ) {
    *candidate = fd_pack_peek_bundle_candidate( ctx->pack, override, bundle_hint );
    ready = pack_tile_yucacl_candidate_ready( ctx, *candidate );
    FD_TEST( ready>=0 ); /* every batch of a slot that is over was evicted */
  }
  return ready;
}

/* pack_tile_yucacl_crank_meta returns the builder to crank with, given
   top_meta, the meta of the first pending bundle (NULL if none, an
   initializer's, or none to crank now).  In client mode the crank is
   for the batch at the head, once it may run, with the builder the
   block engine last reported, as a stock Jito validator cranks a block
   engine bundle.  With no report there is no crank and the batch waits
   (*ready 0): the yucacl tile gives no builder the block before the
   block engine reported one, so only a read the bundle tile's write
   kept tearing gets here.  A crank changes pack: *ready becomes -1
   (look again).

   The config the crank checks changes only when a slot opens (which
   forgets the last check, pack_tile_yucacl_became_leader), and on an
   initializer inserted for a new report (or deleted unscheduled, which
   follows one): once the crank was up to date in this slot
   (pack_tile_yucacl_crank_up_to_date) and the report's seq has not
   moved since, it still is, and there is nothing to crank (*ready
   kept).  The seq is read before the report, and only grows: a report
   newer than the seq, or a read the writer tore, leaves a seq that
   moves on, so the next check runs. */

static inline block_builder_info_t const *
pack_tile_yucacl_crank_meta( fd_pack_ctx_t *              ctx,
                             block_builder_info_t const * top_meta,
                             int                          override,
                             int *                        ready,
                             long                         now ) {
  if( FD_LIKELY( !override || !top_meta ) ) return top_meta;
  if( FD_UNLIKELY( *ready<=0 ) ) return NULL;
  ulong seq = ctx->yucacl_fee ? FD_VOLATILE_CONST( ctx->yucacl_fee->seq ) : 0UL;
  if( FD_LIKELY( ctx->yucacl_crank_ok_seq==seq ) ) return NULL;
  ctx->yucacl_crank_seq = seq;
  *ready = -1;
  if( FD_LIKELY( ctx->yucacl_fee ) ) {
    fd_yucacl_fee_read( ctx->yucacl_fee, ctx->yucacl_fee_meta->commission_pubkey->b, &ctx->yucacl_fee_meta->commission, &ctx->yucacl_fee_valid_until );
  }
  if( FD_UNLIKELY( fd_mem_iszero( ctx->yucacl_fee_meta->commission_pubkey->b, 32UL ) ) ) {
    ctx->yucacl_crank_builder[ FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_V_UNAVAILABLE_IDX ]++;
    *ready = 0;
    return NULL;
  }
  long now_ns = fd_clock_tile_tickcount_to_wallclock( ctx->clock, now );
  ctx->yucacl_crank_builder[ (ctx->yucacl_fee_valid_until-now_ns)<0L ? FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_V_BLOCK_ENGINE_STALE_IDX
                                                                     : FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_V_BLOCK_ENGINE_IDX ]++;
  return ctx->yucacl_fee_meta;
}

/* pack_tile_yucacl_crank_up_to_date: the client mode crank check found
   the crank up to date */

static inline void
pack_tile_yucacl_crank_up_to_date( fd_pack_ctx_t * ctx ) {
  ctx->yucacl_crank_ok_seq = ctx->yucacl_crank_seq;
}

/* pack_tile_yucacl_ib_inserted: the crank queued an initializer */

static inline void
pack_tile_yucacl_ib_inserted( fd_pack_ctx_t * ctx,
                              int             override ) {
  ctx->yucacl_ib_associated    = override;
  ctx->yucacl_ib_slot          = ctx->leader_slot;
  ctx->yucacl_ib_ownership_gen = ctx->yucacl_ownership_gen;
  *ctx->yucacl_prev_config_before_ib = *ctx->crank->prev_config;
}

/* pack_tile_yucacl_ib_deleted: remove_ib deleted an initializer that
   never ran, so the config is as before it.  It may have taken a batch's
   transactions along (one of the same signature).  Without the yucacl
   tile, remove_ib is as stock. */

static inline void
pack_tile_yucacl_ib_deleted( fd_pack_ctx_t * ctx ) {
  if( FD_LIKELY( !ctx->yucacl_status ) ) return;
  *ctx->crank->prev_config = *ctx->yucacl_prev_config_before_ib;
  if( FD_UNLIKELY( pack_tile_yucacl_pending_cnt( ctx ) ) ) pack_tile_yucacl_evict_pending( ctx, PACK_YUCACL_EVICT_PACK_EVICTED );
}

/* pack_tile_yucacl_schedule_flags adds the client mode flags: only the
   batches, every idle execle taking the head (a secondary
   gets BUNDLE|YUCA_SINGLE, so it does not spend the Yuca initializer's
   deferral budget), and YUCA_READY when the candidate may run.  No
   input runs between the peek and here; a crank in between changed
   pack, so it looks again. */

static inline int
pack_tile_yucacl_schedule_flags( fd_pack_ctx_t *    ctx,
                                 int                flags,
                                 int                override,
                                 int                ready,
                                 ulong *            bundle_hint ) {
  if( override ) {
    flags |= FD_PACK_SCHEDULE_YUCA_ONLY;
    if( !(flags & FD_PACK_SCHEDULE_BUNDLE) ) flags |= FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_YUCA_SINGLE;
  }
  if( FD_UNLIKELY( ready<0 ) ) {
    fd_txn_e_t const * candidate = fd_pack_peek_bundle_candidate( ctx->pack, override, bundle_hint );
    ready = pack_tile_yucacl_candidate_ready( ctx, candidate );
  }
  if( FD_LIKELY( ready>0 ) ) flags |= FD_PACK_SCHEDULE_YUCA_READY;
  return flags;
}

/* pack_tile_yucacl_scheduled marks the batch a microblock leads
   scheduled (a microblock holds at most one batch) and gives it the next
   answer number, before the microblock is published. */

static inline void
pack_tile_yucacl_scheduled( fd_pack_ctx_t * ctx,
                            fd_txn_e_t *    microblock ) {
  fd_txn_p_t const * txnp = microblock->txnp;
  if( FD_LIKELY( txnp->source_tpu!=FD_TXN_M_TPU_SOURCE_YUCA || microblock->yucacl.batch_idx ) ) return;
  microblock->yucacl.ord = ctx->yucacl_ord++;
  if( FD_UNLIKELY( !ctx->yucacl_first_schedule_ns ) ) {
    ctx->yucacl_first_schedule_ns = pack_tile_yucacl_now_ns( ctx );
    ulong delay = (ulong)fd_long_max( ctx->yucacl_first_schedule_ns-ctx->yucacl_became_leader_ns, 0L );
    fd_histf_sample( ctx->yucacl_first_schedule_delay, delay );
    if( ctx->yucacl_in_window ) fd_histf_sample( ctx->yucacl_window_first_schedule_delay, delay );
  }
  ulong work_idx = pack_tile_yucacl_work_find( ctx, fd_txn_get_signatures( TXN(txnp), txnp->payload ), 0, NULL );
  if( FD_UNLIKELY( work_idx==ULONG_MAX ) ) return;
  microblock->yucacl.queue_us = pack_tile_yucacl_work_outcome( ctx, work_idx, &microblock->yucacl.not_ready_us, &microblock->yucacl.head_us );
  pack_yucacl_work_t * work = pack_tile_yucacl_work_mark_scheduled( ctx, work_idx );
  work->max_schedule_slot = ctx->leader_slot;
  /* a rebate made room for the head that waited for one */
  if( FD_UNLIKELY( pack_tile_yucacl_work_key( work )==ctx->yucacl_dnf_held ) ) ctx->yucacl_head_blocked[ FD_METRICS_ENUM_YUCACL_HEAD_BLOCKED_V_FIT_IN_GRACE_IDX ]++;
  ctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_SCHEDULED_IDX ]++;
}

/* pack_tile_yucacl_dnf_err: the cost error a batch that does not fit the
   block (FD_PACK_YUCACL_DNF_*) is answered with.  Agave's cost tracker
   limits no microblocks nor bytes: the block's cost stands for them. */

static inline yuca_types_TransactionErrorReason
pack_tile_yucacl_dnf_err( int reason ) {
  switch( reason ) {
  case FD_PACK_YUCACL_DNF_WRITE_COST: return yuca_types_TransactionErrorReason_WOULD_EXCEED_MAX_ACCOUNT_COST_LIMIT;
  case FD_PACK_YUCACL_DNF_ALLOC:      return yuca_types_TransactionErrorReason_WOULD_EXCEED_ACCOUNT_DATA_BLOCK_LIMIT;
  default:                            return yuca_types_TransactionErrorReason_WOULD_EXCEED_MAX_BLOCK_COST_LIMIT;
  }
}

/* pack_tile_yucacl_schedule_done follows a schedule in client mode that
   scheduled cnt transactions.  A Yuca batch at the head that did not
   fit the block (fd_pack_yucacl_does_not_fit) holds the queue while
   cost in flight could make room for it: a microblock on an execle,
   and with CU rebates, for PACK_YUCACL_REBATE_GRACE_NS once every
   execle is idle, the rebates they still owe.  The microblock limit
   never comes back.  With nothing in flight it is answered NotCommitted
   with the cost error at the member that did not fit, and deleted, so
   the next batch becomes the head only once it is answered (as
   Agave answers a batch that does not fit even with nothing in
   flight).  YucaclHeadBlocked says how each such head ended: answered
   with nothing in flight, answered once the grace expired, or run
   because a rebate made room during it.

   A schedule that scheduled nothing also says what the head waits on
   (pack_tile_yucacl_head_wait, flags the schedule's): not ready, not
   fitting the block, or a conflict with work in flight, which
   pack_tile_yucacl_overtake, called first, noted. */

/* pack_tile_yucacl_overtake follows a schedule in client mode (flags
   its own) that scheduled nothing for the execle bank_tile, and
   returns the number of transactions it scheduled there in its place
   (into microblock), 0 if none.  When the head, ready, waits for an
   account in use by work in flight, the first later batch for this
   slot that pack finds free to run ahead of every batch before it
   (fd_pack_yucacl_peek_overtake) runs now.  Only then, the one wait
   in which running it leaves the block as the builder built it:

   - a head that is not ready (an answer unpublished, the slot not
     open, a batch for a later slot) holds every batch, as before: no
     batch runs before the answers ahead of it are out, nor in a slot
     that is not its own;
   - so does a head that does not fit the block: what fits a block
     nearly full depends on what ran before, and the builder ran the
     head first;
   - and a batch for a later slot behind the head: the builder was told
     it holds those behind it (holds_later_slot_batches).

   The accounts compared are those pack resolved at insert, address
   lookup tables included, as for every conflict pack checks.

   The search is not repeated while nothing changed: only once per
   wait of a head, and again after an input was read, a batch was
   scheduled (yucacl_overtake_due) or an execle finished its work (the
   idle ones are not those of the last search), which is all that can
   free an account, make room in the block or add a batch.

   YucaclHeadConflict counts, once per wait of a head on a conflict,
   what the first search found: a batch that ran ahead, batches for
   this slot behind the head and none free, or no batch for this slot
   behind it.  YucaclOvertake counts every search. */

static ulong
pack_tile_yucacl_overtake( fd_pack_ctx_t * ctx,
                           ulong           bank_tile,
                           int             flags,
                           fd_txn_e_t *    microblock ) {
  if( FD_LIKELY( !fd_pack_yucacl_head_conflicts( ctx->pack ) ) ) return 0UL; /* only a ready head does */
  if( FD_UNLIKELY( !pack_tile_yucacl_pending_cnt( ctx ) ) ) return 0UL;        /* the head is the Yuca initializer */
  int new_wait = pack_tile_yucacl_head_wait( ctx, PACK_YUCACL_WAIT( CONFLICT ) );
  if( FD_LIKELY( !new_wait && !ctx->yucacl_overtake_due && ctx->execle_idle_bitset==ctx->yucacl_overtake_idle ) ) return 0UL;
  ctx->yucacl_overtake_due  = 0;
  ctx->yucacl_overtake_idle = ctx->execle_idle_bitset;

  ulong hint;
  fd_txn_e_t const * candidate = fd_pack_yucacl_peek_overtake( ctx->pack, &hint );
  int   runs = 0;
  if( candidate ) {
    ulong idx = pack_tile_yucacl_work_find( ctx, fd_txn_get_signatures( TXN(candidate->txnp), candidate->txnp->payload ), 0, NULL );
    /* It runs if it and every batch it passes are for this slot: one
       for a later slot holds those behind it wherever it waits */
    ulong cur = ctx->yucacl_head_idx;
    for( ulong k=0UL; k<FD_PACK_YUCACL_OVERTAKE_BATCH_MAX && idx!=ULONG_MAX; k++ ) {
      cur = pack_yucacl_work_dlist_iter_fwd_next( cur, ctx->yucacl_pending, ctx->yucacl_work );
      if( FD_UNLIKELY( pack_yucacl_work_dlist_iter_done( cur, ctx->yucacl_pending, ctx->yucacl_work ) ) ) break;
      if( ctx->yucacl_work[ cur ].max_schedule_slot!=ctx->leader_slot ) break;
      if( cur==idx ) {
        runs = ctx->yucacl_work[ idx ].seq_id==candidate->yucacl.seq_id && ctx->yucacl_work[ idx ].scheduler_gen==candidate->yucacl.scheduler_gen;
        break;
      }
    }
  }
  if( new_wait ) {
    ulong next = pack_yucacl_work_dlist_iter_fwd_next( ctx->yucacl_head_idx, ctx->yucacl_pending, ctx->yucacl_work );
    int   none = pack_yucacl_work_dlist_iter_done( next, ctx->yucacl_pending, ctx->yucacl_work ) ||
                 ctx->yucacl_work[ next ].max_schedule_slot!=ctx->leader_slot;
    ctx->yucacl_head_conflict[ runs ? FD_METRICS_ENUM_YUCACL_HEAD_CONFLICT_V_NEXT_RUNNABLE_IDX :
                               none ? FD_METRICS_ENUM_YUCACL_HEAD_CONFLICT_V_NO_NEXT_IDX       :
                                      FD_METRICS_ENUM_YUCACL_HEAD_CONFLICT_V_NEXT_BLOCKED_IDX ]++;
  }
  if( FD_LIKELY( !runs ) ) {
    ctx->yucacl_overtake[ FD_METRICS_ENUM_YUCACL_OVERTAKE_V_NONE_IDX ]++;
    return 0UL;
  }
  ulong cnt = fd_pack_schedule_next_microblock_with_bundle_hint( ctx->pack, CUS_PER_MICROBLOCK, bank_tile, flags, hint, microblock );
  ctx->yucacl_overtake_tried = 1; /* that schedule's failure, if any, is not the head's */
  ctx->yucacl_overtake[ cnt ? FD_METRICS_ENUM_YUCACL_OVERTAKE_V_RAN_IDX : FD_METRICS_ENUM_YUCACL_OVERTAKE_V_REFUSED_IDX ]++;
  return cnt;
}

static void
pack_tile_yucacl_schedule_done( fd_pack_ctx_t * ctx,
                                ulong           cnt,
                                int             flags ) {
  int tried = ctx->yucacl_overtake_tried;
  ctx->yucacl_overtake_tried = 0;
  if( FD_LIKELY( cnt ) ) ctx->yucacl_overtake_due = 1;
  if( !cnt && !tried && !fd_pack_yucacl_head_conflicts( ctx->pack ) ) {
    ulong dnf_idx;
    int state = !(flags & FD_PACK_SCHEDULE_YUCA_READY)                                    ? PACK_YUCACL_WAIT( NOT_READY    ) :
                fd_pack_yucacl_does_not_fit( ctx->pack, &dnf_idx )!=FD_PACK_YUCACL_DNF_NONE ? PACK_YUCACL_WAIT( DOES_NOT_FIT ) :
                                                                                            PACK_YUCACL_WAIT( NOT_READY    );
    pack_tile_yucacl_head_wait( ctx, state );
  }
  int idle = ctx->execle_idle_bitset==fd_ulong_mask_lsb( (int)ctx->execle_cnt );
  if( FD_LIKELY( cnt || !idle ) ) {
    ctx->yucacl_dnf_idle_ns = 0L;
    ctx->yucacl_dnf_held    = ULONG_MAX;
  }
  if( FD_LIKELY( cnt || tried ) ) return;

  ulong txn_idx;
  int   reason = fd_pack_yucacl_does_not_fit( ctx->pack, &txn_idx );
  if( FD_LIKELY( reason==FD_PACK_YUCACL_DNF_NONE ) ) return;
  int waits = reason!=FD_PACK_YUCACL_DNF_MICROBLOCK;
  if( FD_LIKELY( waits && !idle ) ) return;
  waits &= !!ctx->use_consumed_cus;

  /* Nothing changed pack since the schedule: the head is the batch that
     did not fit, ready, so tracked */
  ulong hint;
  fd_txn_e_t const * head = fd_pack_peek_bundle_candidate( ctx->pack, 1, &hint );
  FD_TEST( head && head->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA && !head->yucacl.batch_idx );
  ulong work_idx = pack_tile_yucacl_work_find( ctx, fd_txn_get_signatures( TXN(head->txnp), head->txnp->payload ), 0, NULL );
  FD_TEST( work_idx!=ULONG_MAX && ctx->yucacl_work[ work_idx ].seq_id==head->yucacl.seq_id );
  pack_yucacl_work_t const * work = &ctx->yucacl_work[ work_idx ];
  FD_TEST( txn_idx<work->txn_cnt );

  if( waits ) {
    long now_ns = pack_tile_yucacl_now_ns( ctx );
    if( !ctx->yucacl_dnf_idle_ns ) {
      ctx->yucacl_dnf_idle_ns = now_ns;
      ctx->yucacl_dnf_held    = pack_tile_yucacl_work_key( work );
    }
    if( now_ns-ctx->yucacl_dnf_idle_ns<PACK_YUCACL_REBATE_GRACE_NS ) return;
  }
  ctx->yucacl_head_blocked[ waits ? FD_METRICS_ENUM_YUCACL_HEAD_BLOCKED_V_GRACE_EXPIRED_IDX : FD_METRICS_ENUM_YUCACL_HEAD_BLOCKED_V_NOTHING_IN_FLIGHT_IDX ]++;
  ctx->yucacl_dnf_held = ULONG_MAX;

  fd_yucacl_result_t res = fd_yucacl_result_base( work->seq_id, work->scheduler_gen, work->max_schedule_slot, work->txn_cnt );
  fd_yucacl_result_mark_not_committed_txn_error( &res, txn_idx, pack_tile_yucacl_dnf_err( reason ) );
  fd_yucacl_result_mark_sanitize_success_all( &res );
  ulong deleted = fd_pack_delete_yucacl_bundle( ctx->pack, (fd_ed25519_sig_t const *)(void const *)work->sig[ 0 ], work->seq_id, work->scheduler_gen );
  FD_MCNT_INC( PACK, TXN_EVICTED, deleted );
  res.queue_us = pack_tile_yucacl_work_outcome( ctx, work_idx, &res.not_ready_us, &res.head_us );
  pack_tile_yucacl_work_remove( ctx, work_idx );
  ctx->yucacl_dropped[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_DOES_NOT_FIT_IDX ]++;
  pack_tile_yucacl_enqueue_result( ctx, &res );
}

/* pack_tile_yucacl_count_local_txn: in client mode a transaction that
   is neither a bundle member nor the builder's goes into pack as stock
   does, and is counted by its source_tpu (a FD_TXN_M_TPU_SOURCE_*) and
   when it came (pack_tile_yucacl_local_phase): client mode schedules
   only the builder's batches (YUCA_ONLY drops SCHEDULE_TXN), so it
   waits for a slot pack packs itself, a hand-back or a slot taken back
   (pack_tile_yucacl_reclaim).  Gossip advertises the builder's TPU,
   which takes that traffic, and the yucacl tile forwards a copy of what
   still comes here to a builder that takes it (fd_yucacl_txn.c).  One
   the builder lands is deleted from pack when motor reports it.  It
   cannot cost a batch its place: a batch's insert evicts stock
   transactions to make room (delete_worst never prefers a bundle to
   one), a stock insert never evicts a bundle, the bundle cap counts
   bundles only, and pack's signature map takes the same signature
   twice.  The labels of YucaclLocalHeld are by source, then phase: a
   transaction's is 3*source+phase. */

#define PACK_YUCACL_PHASE_BEFORE    (0UL)
#define PACK_YUCACL_PHASE_IN_WINDOW (1UL)
#define PACK_YUCACL_PHASE_AFTER     (2UL)

#define LOCAL_HELD( v ) FD_METRICS_ENUM_YUCACL_LOCAL_HELD_V_##v##_IDX
FD_STATIC_ASSERT( LOCAL_HELD( OTHER_BEFORE        )==PACK_YUCACL_PHASE_BEFORE,                               yucacl_local_held );
FD_STATIC_ASSERT( LOCAL_HELD( OTHER_IN_WINDOW     )==PACK_YUCACL_PHASE_IN_WINDOW,                            yucacl_local_held );
FD_STATIC_ASSERT( LOCAL_HELD( OTHER_AFTER         )==PACK_YUCACL_PHASE_AFTER,                                yucacl_local_held );
FD_STATIC_ASSERT( LOCAL_HELD( QUIC_BEFORE         )==3UL*FD_TXN_M_TPU_SOURCE_QUIC,                           yucacl_local_held );
FD_STATIC_ASSERT( LOCAL_HELD( UDP_BEFORE          )==3UL*FD_TXN_M_TPU_SOURCE_UDP,                            yucacl_local_held );
FD_STATIC_ASSERT( LOCAL_HELD( GOSSIP_BEFORE       )==3UL*FD_TXN_M_TPU_SOURCE_GOSSIP,                         yucacl_local_held );
FD_STATIC_ASSERT( LOCAL_HELD( BLOCK_ENGINE_BEFORE )==3UL*FD_TXN_M_TPU_SOURCE_BUNDLE,                         yucacl_local_held );
FD_STATIC_ASSERT( LOCAL_HELD( OWN_SEND_BEFORE     )==3UL*FD_TXN_M_TPU_SOURCE_TXSEND,                         yucacl_local_held );
FD_STATIC_ASSERT( LOCAL_HELD( OWN_SEND_AFTER      )==3UL*FD_TXN_M_TPU_SOURCE_TXSEND+PACK_YUCACL_PHASE_AFTER, yucacl_local_held );
FD_STATIC_ASSERT( FD_METRICS_ENUM_YUCACL_LOCAL_HELD_CNT==18UL,                                                yucacl_local_held );
#undef LOCAL_HELD

/* pack_tile_yucacl_local_phase: when a local transaction came against
   this validator's leader windows, by replay's last next leader message
   (the slot replay reset to and the next leader slot) and the leader slots
   pack opens.  In the window: pack packs a leader slot, or one of the
   window ended and replay names a later slot of it.  Before: replay
   names a next leader slot pack has not opened, at most
   FD_YUCACL_FWD_LEAD_SLOTS past the reset slot (where the yucacl tile
   forwards from).  After: the rest, a window with no next leader slot
   known among them. */

static inline ulong
pack_tile_yucacl_local_phase( fd_pack_ctx_t const * ctx ) {
  ulong next = ctx->yucacl_next_leader_slot;
  ulong last = ctx->yucacl_last_finished_slot;
  if( ctx->leader_slot!=ULONG_MAX ) return PACK_YUCACL_PHASE_IN_WINDOW;
  if( next==ULONG_MAX ) return PACK_YUCACL_PHASE_AFTER;
  if( last!=ULONG_MAX && last%FD_EPOCH_SLOTS_PER_ROTATION!=FD_EPOCH_SLOTS_PER_ROTATION-1UL &&
      next/FD_EPOCH_SLOTS_PER_ROTATION==last/FD_EPOCH_SLOTS_PER_ROTATION ) return PACK_YUCACL_PHASE_IN_WINDOW;
  ulong reset = ctx->yucacl_next_leader_reset_slot;
  if( next>reset && next-reset<=FD_YUCACL_FWD_LEAD_SLOTS && ( last==ULONG_MAX || next>last ) ) return PACK_YUCACL_PHASE_BEFORE;
  return PACK_YUCACL_PHASE_AFTER;
}

/* pack_tile_yucacl_local_lead samples, for a QUIC transaction or Block
   Engine packet outside the window, the time to the next window's first
   slot: replay's message came as the reset slot ended, so that slot
   opens next-reset-1 slots of PACK_YUCACL_LEAD_SLOT_NS later, at most
   FD_YUCACL_FWD_LEAD_SLOTS ahead. */

static inline void
pack_tile_yucacl_local_lead( fd_pack_ctx_t * ctx ) {
  ulong next  = ctx->yucacl_next_leader_slot;
  ulong reset = ctx->yucacl_next_leader_reset_slot;
  ulong last  = ctx->yucacl_last_finished_slot;
  if( FD_UNLIKELY( next==ULONG_MAX || next<=reset || ( last!=ULONG_MAX && next<=last ) ) ) return; /* none, or one pack opened */
  long cap   = (long)FD_YUCACL_FWD_LEAD_SLOTS*PACK_YUCACL_LEAD_SLOT_NS;
  long slots = (long)fd_ulong_min( next-reset-1UL, FD_YUCACL_FWD_LEAD_SLOTS );
  long lead  = ctx->yucacl_next_leader_ns + slots*PACK_YUCACL_LEAD_SLOT_NS - pack_tile_yucacl_now_ns( ctx );
  fd_histf_sample( ctx->yucacl_local_lead, (ulong)fd_long_min( fd_long_max( lead, 0L ), cap ) );
}

static inline void
pack_tile_yucacl_count_local_txn( fd_pack_ctx_t * ctx,
                                  uchar           source_tpu,
                                  uchar const *   sig ) {
  if( FD_LIKELY( !ctx->yucacl_override ) ) return;
  ulong source = fd_ulong_if( source_tpu<=FD_TXN_M_TPU_SOURCE_TXSEND, source_tpu, 0UL );
  ulong phase  = pack_tile_yucacl_local_phase( ctx );
  ctx->yucacl_local_held[ 3UL*source+phase ]++;
  if( FD_UNLIKELY( phase!=PACK_YUCACL_PHASE_IN_WINDOW &&
                   ( source==FD_TXN_M_TPU_SOURCE_QUIC || source==FD_TXN_M_TPU_SOURCE_BUNDLE ) ) ) {
    pack_tile_yucacl_local_lead( ctx );
  }
  if( FD_UNLIKELY( sig[ 0 ]<FD_YUCACL_SIG_SAMPLE_BELOW && !ctx->yucacl_slot_due ) ) { /* due: the slot ended, its frag is complete */
    fd_yucacl_slot_t * slot = ctx->yucacl_slot;
    if( slot->sig_sampled<FD_YUCACL_SLOT_SIG_MAX ) fd_memcpy( slot->sig[ slot->sig_sampled ], sig, 64UL );
    slot->sig_sampled++;
  }
  if( FD_UNLIKELY( sig[ 0 ]<FD_YUCACL_SIG_SAMPLE_BELOW && phase==PACK_YUCACL_PHASE_AFTER && source==FD_TXN_M_TPU_SOURCE_BUNDLE ) ) {
    if( ctx->yucacl_held_outside_sampled<FD_YUCACL_SLOT_SIG_MAX ) fd_memcpy( ctx->yucacl_held_outside_sig[ ctx->yucacl_held_outside_sampled ], sig, 64UL );
    ctx->yucacl_held_outside_sampled++;
  }
}

/* pack_tile_yucacl_next_leader takes replay's next leader message, as
   it comes (pack reads replay_out reliably) */

static inline void
pack_tile_yucacl_next_leader( fd_pack_ctx_t *                 ctx,
                              fd_replay_next_leader_t const * msg ) {
  ctx->yucacl_next_leader_reset_slot = msg->slot;
  ctx->yucacl_next_leader_slot = msg->next_leader_slot;
  ctx->yucacl_next_leader_ns   = pack_tile_yucacl_now_ns( ctx );
}

/* pack_tile_yucacl_preprocess_failed answers a batch a member of which
   failed verify, dedup or resolv (SANITIZE_ERROR at it), after giving up
   the batch being assembled. */

static void
pack_tile_yucacl_preprocess_failed( fd_pack_ctx_t *    ctx,
                                    fd_txn_m_t const * txnm ) {
  ulong bundle_id = (ulong)txnm->yucacl.seq_id+1UL;
  if( FD_UNLIKELY( ctx->yucacl_cur->is_yucacl ) ) {
    if( FD_UNLIKELY( ctx->yucacl_cur->id!=bundle_id ||
                     ctx->yucacl_cur->scheduler_gen!=txnm->yucacl.scheduler_gen ||
                     ctx->yucacl_cur->ownership_gen!=txnm->yucacl.ownership_gen ) ) {
      pack_tile_yucacl_abandon_cur( ctx, PACK_YUCACL_ABANDON_NEW_BATCH );
    } else {
      FD_TEST( ctx->yucacl_cur->txn_received==txnm->yucacl.batch_idx );
      if( FD_LIKELY( ctx->yucacl_cur->bundle ) ) fd_pack_insert_bundle_cancel( ctx->pack, ctx->yucacl_cur->bundle, ctx->yucacl_cur->txn_cnt );
      ctx->yucacl_cur->bundle = NULL;
      ctx->yucacl_cur->is_yucacl  = 0;
    }
  }
  fd_yucacl_result_t res = fd_yucacl_result_deser_err( txnm->yucacl.seq_id, txnm->yucacl.scheduler_gen, txnm->yucacl.max_schedule_slot,
                                                       txnm->yucacl.txn_cnt, txnm->yucacl.batch_idx,
                                                       yuca_types_DeserializationErrorReason_SANITIZE_ERROR );
  ctx->yucacl_dropped[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_PREPROCESS_FAILED_IDX ]++;
  res.queue_us = pack_tile_yucacl_first_outcome( ctx, txnm->first_seen_nanos );
  pack_tile_yucacl_enqueue_result( ctx, &res );
  ctx->is_bundle = PACK_TILE_BUNDLE_KIND_NONE;
}

/* pack_tile_yucacl_during_frag, at the start of during_frag for a
   resolv frag: a Yuca frag of an older generation is dropped, and
   one that failed upstream answered.  Returns 0 if during_frag is done
   with the frag. */

static inline int
pack_tile_yucacl_during_frag( fd_pack_ctx_t *    ctx,
                              fd_txn_m_t const * txnm ) {
  if( FD_LIKELY( txnm->source_tpu!=FD_TXN_M_TPU_SOURCE_YUCA ) ) return 1;
  pack_tile_yucacl_sync_gen( ctx );
  if( FD_UNLIKELY( txnm->yucacl.ownership_gen!=ctx->yucacl_ownership_gen ) ) {
    if( !txnm->yucacl.batch_idx ) {
      ctx->yucacl_dropped[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_RETIRED_IDX ]++;
      pack_tile_yucacl_first_outcome( ctx, txnm->first_seen_nanos );
    }
    ctx->is_bundle = PACK_TILE_BUNDLE_KIND_NONE;
    return 0;
  }
  FD_TEST( txnm->yucacl.txn_cnt>0U && txnm->yucacl.txn_cnt<=FD_PACK_MAX_TXN_PER_BUNDLE );
  FD_TEST( txnm->yucacl.batch_idx<txnm->yucacl.txn_cnt );
  /* The builder works on that slot (pack_tile_yucacl_after_credit_begin) */
  ctx->yucacl_batch_seen[ txnm->yucacl.max_schedule_slot%PACK_YUCACL_SEEN_CNT ] = txnm->yucacl.max_schedule_slot;
  if( FD_UNLIKELY( txnm->yucacl.preprocess_failed ) ) {
    pack_tile_yucacl_preprocess_failed( ctx, txnm );
    return 0;
  }
  return 1;
}

/* pack_tile_yucacl_bundle_spot starts or continues assembling the batch
   txnm belongs to and points cur_spot at its member.  sig is the resolv
   frag sig (the blockhash's block height).  Returns 0 if during_frag is
   done with the frag (a member out of order, or of a batch that already
   failed). */

static inline int
pack_tile_yucacl_bundle_spot( fd_pack_ctx_t *    ctx,
                              fd_txn_m_t const * txnm,
                              ulong              sig ) {
  ulong bundle_id = (ulong)txnm->yucacl.seq_id+1UL;
  FD_TEST( txnm->block_engine.bundle_id==fd_ulong_if( txnm->yucacl.revert_on_error, bundle_id, 0UL ) );
  FD_TEST( txnm->block_engine.bundle_txn_cnt==fd_ulong_if( txnm->yucacl.revert_on_error && !txnm->yucacl.batch_idx, (ulong)txnm->yucacl.txn_cnt, 0UL ) );
  FD_TEST( txnm->yucacl.revert_on_error || txnm->yucacl.txn_cnt==1U );

  ctx->is_bundle = PACK_TILE_BUNDLE_KIND_YUCACL;
  if( FD_UNLIKELY( txnm->yucacl.batch_idx ) ) {
    /* A later member only continues the next member of this batch */
    if( FD_UNLIKELY( !ctx->yucacl_cur->is_yucacl ||
                     ctx->yucacl_cur->id!=bundle_id ||
                     ctx->yucacl_cur->scheduler_gen!=txnm->yucacl.scheduler_gen ||
                     ctx->yucacl_cur->ownership_gen!=txnm->yucacl.ownership_gen ||
                     txnm->yucacl.batch_idx!=ctx->yucacl_cur->txn_received ) ) {
      ctx->is_bundle = PACK_TILE_BUNDLE_KIND_NONE;
      return 0;
    }
    if( FD_UNLIKELY( !ctx->yucacl_cur->bundle ) ) return 0; /* the batch already failed, or its slot ended */
  } else if( FD_LIKELY( !ctx->yucacl_cur->bundle ||
                        !ctx->yucacl_cur->is_yucacl ||
                        ctx->yucacl_cur->id!=bundle_id ||
                        ctx->yucacl_cur->txn_received ) ) {
    if( FD_UNLIKELY( ctx->yucacl_cur->is_yucacl && ctx->yucacl_cur->txn_received!=ctx->yucacl_cur->txn_cnt ) ) {
      pack_tile_yucacl_abandon_cur( ctx, PACK_YUCACL_ABANDON_NEW_BATCH );
    }

    ctx->yucacl_cur->id                   = bundle_id;
    ctx->yucacl_cur->txn_cnt              = txnm->yucacl.txn_cnt;
    ctx->yucacl_cur->txn_received         = 0UL;
    ctx->yucacl_cur->min_blockhash_height = ULONG_MAX;
    ctx->yucacl_cur->bundle               = fd_pack_insert_bundle_init( ctx->pack, ctx->yucacl_cur->_txn, txnm->yucacl.txn_cnt );

    ctx->yucacl_cur->max_schedule_slot = txnm->yucacl.max_schedule_slot;
    ctx->yucacl_cur->rx_ns             = txnm->first_seen_nanos;
    ctx->yucacl_cur->scheduler_gen     = txnm->yucacl.scheduler_gen;
    ctx->yucacl_cur->ownership_gen     = txnm->yucacl.ownership_gen;
    ctx->yucacl_cur->is_yucacl         = 1;
    ctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_RECEIVED_IDX ]++;
  }

  FD_TEST( txnm->yucacl.txn_cnt==ctx->yucacl_cur->txn_cnt );
  ctx->cur_spot = ctx->yucacl_cur->bundle[ txnm->yucacl.batch_idx ];
  ctx->cur_spot->yucacl.seq_id          = txnm->yucacl.seq_id;
  ctx->cur_spot->yucacl.scheduler_gen   = txnm->yucacl.scheduler_gen;
  ctx->cur_spot->yucacl.batch_idx       = txnm->yucacl.batch_idx;
  ctx->cur_spot->yucacl.revert_on_error = txnm->yucacl.revert_on_error;
  ctx->cur_spot->yucacl.queue_us        = 0;
  ctx->cur_spot->yucacl.not_ready_us    = 0;
  ctx->cur_spot->yucacl.head_us         = 0;
  ctx->yucacl_cur->min_blockhash_height = fd_ulong_min( ctx->yucacl_cur->min_blockhash_height, sig );
  return 1;
}

/* pack_tile_yucacl_insert_reject answers a batch pack refused to insert */

static inline void
pack_tile_yucacl_insert_reject( fd_pack_ctx_t * ctx,
                                uint            seq_id,
                                ushort          scheduler_gen,
                                ulong           max_schedule_slot,
                                uchar           txn_cnt,
                                ulong           reject_txn_idx,
                                int             pack_rc,
                                ushort          queue_us ) {
  fd_yucacl_result_t res = fd_yucacl_result_base( seq_id, scheduler_gen, max_schedule_slot, txn_cnt );
  if( FD_UNLIKELY( pack_rc==FD_PACK_INSERT_REJECT_PRIORITY || pack_rc==FD_PACK_INSERT_REJECT_DUPLICATE ) ) {
    res.scheduling_error = yuca_types_SchedulingError_CONTAINER_FULL;
  } else if( FD_UNLIKELY( pack_rc==FD_PACK_INSERT_REJECT_INSTR_ACCT_CNT ) ) {
    res = fd_yucacl_result_deser_err( seq_id, scheduler_gen, max_schedule_slot, txn_cnt, (uchar)fd_ulong_min( reject_txn_idx, txn_cnt-1U ),
                                      yuca_types_DeserializationErrorReason_SANITIZE_ERROR );
  } else {
    fd_yucacl_result_mark_not_committed_txn_error( &res, fd_ulong_min( reject_txn_idx, txn_cnt-1U ), fd_yucacl_txn_err_from_pack_insert( pack_rc ) );
    fd_yucacl_result_mark_sanitize_success_all( &res );
  }
  res.queue_us = queue_us;
  pack_tile_yucacl_enqueue_result( ctx, &res );
}

/* pack_tile_yucacl_batch_done: the last member of the batch arrived */

static __attribute__((noinline)) void
pack_tile_yucacl_batch_done( fd_pack_ctx_t * ctx ) {
  uint   seq_id            = (uint)( ctx->yucacl_cur->id-1UL );
  uchar  txn_cnt           = (uchar)ctx->yucacl_cur->txn_cnt;
  ulong  max_schedule_slot = ctx->yucacl_cur->max_schedule_slot;
  ushort scheduler_gen     = ctx->yucacl_cur->scheduler_gen;
  long   rx_ns             = ctx->yucacl_cur->rx_ns;
  ctx->yucacl_cur->is_yucacl = 0;

  if( FD_UNLIKELY( pack_tile_yucacl_target_expired( ctx, max_schedule_slot ) ) ) {
    fd_yucacl_result_t res = fd_yucacl_result_sched_err( seq_id, scheduler_gen, max_schedule_slot, txn_cnt, yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
    ctx->yucacl_dropped[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_OUTSIDE_SLOT_IDX ]++;
    res.queue_us = pack_tile_yucacl_first_outcome( ctx, rx_ns );
    pack_tile_yucacl_enqueue_result( ctx, &res );
    fd_pack_insert_bundle_cancel( ctx->pack, ctx->yucacl_cur->bundle, ctx->yucacl_cur->txn_cnt );
    ctx->yucacl_cur->bundle = NULL;
    return;
  }

  fd_ed25519_sig_t sigs[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  for( ulong i=0UL; i<txn_cnt; i++ ) {
    fd_txn_p_t const * txnp = ctx->yucacl_cur->bundle[ i ]->txnp;
    fd_memcpy( sigs[ i ], fd_txn_get_signatures( TXN(txnp), txnp->payload ), sizeof(fd_ed25519_sig_t) );
  }

  /* A batch that leads with the first signature of one already
     scheduled is refused; one pending is replaced if it is the same
     batch sent again, else this one is refused, so the older keeps the
     answer it is owed.  A pending one counts only while pack holds a
     Yuca batch it leads (a signature of an unrelated transaction does
     not count); pack's lookup, which hashes the whole signature, only
     once the work index found one. */
  int   duplicate     = 0;
  ulong duplicate_idx = pack_tile_yucacl_work_find( ctx, sigs[ 0 ], 1, NULL );
  if( FD_LIKELY( duplicate_idx==ULONG_MAX ) ) {
    ulong pending_idx = pack_tile_yucacl_work_find( ctx, sigs[ 0 ], 0, NULL );
    if( FD_UNLIKELY( pending_idx!=ULONG_MAX &&
                     fd_pack_contains_yucacl_bundle( ctx->pack, (fd_ed25519_sig_t const *)(void const *)sigs[ 0 ], 0U, 0U, 0 ) ) ) {
      duplicate_idx = pending_idx;
    }
  }
  if( FD_UNLIKELY( duplicate_idx!=ULONG_MAX ) ) {
    pack_yucacl_work_t const * dup = &ctx->yucacl_work[ duplicate_idx ];
    if( FD_LIKELY( !dup->scheduled && dup->seq_id==seq_id && dup->scheduler_gen==scheduler_gen &&
                   dup->max_schedule_slot==max_schedule_slot ) ) {
      pack_tile_yucacl_work_remove( ctx, duplicate_idx );
      ulong deleted = fd_pack_delete_yucacl_bundle( ctx->pack, (fd_ed25519_sig_t const *)(void const *)sigs[ 0 ], seq_id, scheduler_gen );
      FD_MCNT_INC( PACK, TXN_EVICTED, deleted );
    } else {
      duplicate = 1;
    }
  }

  int   result         = FD_PACK_INSERT_REJECT_DUPLICATE;
  ulong reject_txn_idx = 0UL;
  if( FD_UNLIKELY( duplicate ) ) {
    fd_pack_insert_bundle_cancel( ctx->pack, ctx->yucacl_cur->bundle, ctx->yucacl_cur->txn_cnt );
  } else {
    ulong deleted;
    long insert_duration = -fd_tickcount();
    result = fd_pack_insert_bundle_fini( ctx->pack, ctx->yucacl_cur->bundle, ctx->yucacl_cur->txn_cnt,
                                         ctx->yucacl_cur->min_blockhash_height, FD_PACK_IB_TYPE_NONE, NULL, &deleted );
    insert_duration += fd_tickcount();
    reject_txn_idx   = fd_pack_insert_bundle_reject_txn_idx( ctx->pack );
    if( FD_UNLIKELY( deleted ) ) pack_tile_yucacl_maybe_reconcile( ctx );
    FD_MCNT_INC( PACK, TXN_EVICTED, deleted );
    ctx->insert_result[ result + FD_PACK_INSERT_RETVAL_OFF ] += ctx->yucacl_cur->txn_received;
    fd_histf_sample( ctx->insert_duration, (ulong)insert_duration );
  }
  ctx->yucacl_cur->bundle = NULL;

  if( FD_UNLIKELY( result<0 ) ) {
    ctx->yucacl_dropped[ duplicate ? FD_METRICS_ENUM_YUCACL_PACK_DROP_V_DUPLICATE_IDX : FD_METRICS_ENUM_YUCACL_PACK_DROP_V_INSERT_REFUSED_IDX ]++;
    pack_tile_yucacl_insert_reject( ctx, seq_id, scheduler_gen, max_schedule_slot, txn_cnt, reject_txn_idx, result,
                                    pack_tile_yucacl_first_outcome( ctx, rx_ns ) );
    return;
  }
  if( FD_UNLIKELY( !pack_tile_yucacl_append_work( ctx, sigs, seq_id, scheduler_gen, max_schedule_slot, txn_cnt, rx_ns ) ) ) {
    ulong deleted = fd_pack_delete_yucacl_bundle( ctx->pack, (fd_ed25519_sig_t const *)(void const *)sigs[ 0 ], seq_id, scheduler_gen );
    FD_MCNT_INC( PACK, TXN_EVICTED, deleted );
    fd_yucacl_result_t res = fd_yucacl_result_sched_err( seq_id, scheduler_gen, max_schedule_slot, txn_cnt, yuca_types_SchedulingError_CONTAINER_FULL );
    ctx->yucacl_dropped[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_NO_ROOM_IDX ]++;
    res.queue_us = pack_tile_yucacl_first_outcome( ctx, rx_ns );
    pack_tile_yucacl_enqueue_result( ctx, &res );
    return;
  }
  ctx->yucacl_batch[ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_ACCEPTED_IDX ]++;
  if( FD_UNLIKELY( ctx->leader_slot!=ULONG_MAX && !ctx->yucacl_first_insert_ns ) ) ctx->yucacl_first_insert_ns = pack_tile_yucacl_now_ns( ctx );
}

/* pack_tile_yucacl_resolv_after_frag handles the resolv frags the
   client mode owns: a batch member, and a frag dropped without a
   cur_spot.
   Returns 1 if it consumed the frag (cur_spot then NULL). */

static inline int
pack_tile_yucacl_resolv_after_frag( fd_pack_ctx_t * ctx ) {
  if( FD_LIKELY( ctx->is_bundle==PACK_TILE_BUNDLE_KIND_NONE ) ) return !ctx->cur_spot;
  if( FD_LIKELY( ctx->is_bundle==PACK_TILE_BUNDLE_KIND_BLOCK_ENGINE ) ) return 0;
  ctx->yucacl_cur->txn_received++;
  if( FD_UNLIKELY( !ctx->cur_spot ) ) {
    /* A member of a batch whose slot ended while it was assembled: the
       whole batch answered once its last member came */
    if( FD_LIKELY( ctx->yucacl_cur->txn_received==ctx->yucacl_cur->txn_cnt ) ) {
      fd_yucacl_result_t res = fd_yucacl_result_sched_err( (uint)( ctx->yucacl_cur->id-1UL ), ctx->yucacl_cur->scheduler_gen,
                                                           ctx->yucacl_cur->max_schedule_slot, (uchar)ctx->yucacl_cur->txn_cnt,
                                                           yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
      ctx->yucacl_dropped[ FD_METRICS_ENUM_YUCACL_PACK_DROP_V_OUTSIDE_SLOT_IDX ]++;
      res.queue_us = pack_tile_yucacl_first_outcome( ctx, ctx->yucacl_cur->rx_ns );
      pack_tile_yucacl_enqueue_result( ctx, &res );
      ctx->yucacl_cur->is_yucacl = 0;
    }
  } else {
    FD_TEST( ctx->cur_spot->yucacl.batch_idx==ctx->yucacl_cur->txn_received-1UL );
    if( FD_UNLIKELY( ctx->yucacl_cur->txn_received==ctx->yucacl_cur->txn_cnt ) ) pack_tile_yucacl_batch_done( ctx );
  }
  ctx->cur_spot = NULL;
  return 1;
}

/* pack_tile_yucacl_became_leader: the batches whose slot is over go,
   the scheduled ones of earlier slots are forgotten.  A batch for this
   slot kept pending from before it opened is its first insert.  A slot
   past the first of its leader window, on our previous slot, is
   in_window: it builds on a block of ours (the window's first builds on
   a block of the cluster's). */

static inline void
pack_tile_yucacl_became_leader( fd_pack_ctx_t * ctx ) {
  long now_ns = pack_tile_yucacl_now_ns( ctx );
  fd_became_leader_t const * bl = ctx->_became_leader;
  ctx->yucacl_became_leader_ns  = now_ns;
  ctx->yucacl_first_insert_ns   = 0L;
  ctx->yucacl_first_schedule_ns = 0L;
  ctx->yucacl_in_window         = ( ctx->leader_slot % FD_EPOCH_SLOTS_PER_ROTATION )!=0UL && bl->has_parent &&
                                  bl->parent_slot==ctx->yucacl_last_finished_slot;
  if( FD_LIKELY( !ctx->yucacl_status ) ) return;
  if( FD_UNLIKELY( ctx->yucacl_reclaim_until ) ) {
    if( ctx->leader_slot<=ctx->yucacl_reclaim_until ) {
      ctx->yucacl_reclaim[ FD_METRICS_ENUM_YUCACL_RECLAIM_V_WINDOW_IDX ]++; /* pack stayed stock since */
    } else {
      /* Past the window taken back: the slot opens in the mode the
         status word says, as one between leader slots would have */
      ctx->yucacl_reclaim_until = 0UL;
      pack_tile_yucacl_sync_gen( ctx );
      int override = pack_tile_yucacl_override_active( ctx );
      if( override!=ctx->yucacl_override ) pack_tile_yucacl_set_mode( ctx, override );
    }
  }
  pack_tile_yucacl_slot_open( ctx );
  ctx->yucacl_crank_ok_seq = ULONG_MAX; /* the slot's tip config is the bank's */
  pack_tile_yucacl_evict_pending( ctx, PACK_YUCACL_EVICT_MISSED );
  for( ulong i = pack_yucacl_work_dlist_iter_fwd_init( ctx->yucacl_pending, ctx->yucacl_work );
       !pack_yucacl_work_dlist_iter_done( i, ctx->yucacl_pending, ctx->yucacl_work );
       i = pack_yucacl_work_dlist_iter_fwd_next( i, ctx->yucacl_pending, ctx->yucacl_work ) ) {
    if( FD_LIKELY( ctx->yucacl_work[ i ].max_schedule_slot==ctx->leader_slot ) ) {
      ctx->yucacl_first_insert_ns = now_ns;
      break;
    }
  }
  for( ulong i = pack_yucacl_work_dlist_iter_fwd_init( ctx->yucacl_scheduled, ctx->yucacl_work );
       !pack_yucacl_work_dlist_iter_done( i, ctx->yucacl_scheduled, ctx->yucacl_work ); ) {
    ulong next = pack_yucacl_work_dlist_iter_fwd_next( i, ctx->yucacl_scheduled, ctx->yucacl_work );
    if( FD_UNLIKELY( ctx->yucacl_work[ i ].max_schedule_slot<ctx->leader_slot ) ) pack_tile_yucacl_work_remove( ctx, i );
    i = next;
  }
}

/* pack_tile_yucacl_executed_txn follows an executed_txn frag (sig, a
   FD_YUCACL_EXECUTED_TXN_*): a scheduled batch is done once every
   member is reported.  Returns 1 if pack then deletes the signature as
   executed (it landed). */

static inline int
pack_tile_yucacl_executed_txn( fd_pack_ctx_t * ctx,
                               ulong           sig ) {
  if( FD_UNLIKELY( sig>FD_YUCACL_EXECUTED_TXN_UNLANDED ) ) return 0;
  int unlanded = sig==FD_YUCACL_EXECUTED_TXN_UNLANDED;
  if( FD_LIKELY( ctx->yucacl_scheduled_cnt ) ) {
    uchar matched_idx = UCHAR_MAX;
    ulong work_idx = pack_tile_yucacl_work_find( ctx, ctx->executed_txn_sig, 1, &matched_idx );
    if( FD_UNLIKELY( work_idx!=ULONG_MAX ) ) {
      pack_yucacl_work_t * work = &ctx->yucacl_work[ work_idx ];
      pack_tile_yucacl_index_remove_one( ctx, work_idx, matched_idx );
      work->saw_unlanded |= (uchar)unlanded;
      if( FD_UNLIKELY( !work->indexed_mask ) ) {
        ctx->yucacl_batch[ work->saw_unlanded ? FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_UNLANDED_IDX : FD_METRICS_ENUM_YUCACL_BATCH_STAGE_V_LANDED_IDX ]++;
        pack_tile_yucacl_work_remove( ctx, work_idx );
      }
    }
  }
  return !unlanded;
}

static inline void
pack_tile_yucacl_metrics_write( fd_pack_ctx_t * ctx ) {
  if( FD_LIKELY( !ctx->yucacl_status ) ) return;
  FD_MCNT_SET      ( PACK, YUCACL_TAKEOVER_DEFERRED,  ctx->yucacl_takeover_deferred );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_RECLAIM,            ctx->yucacl_reclaim           );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_BATCH_ABANDONED,    ctx->yucacl_abandoned      );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_HEAD_BLOCKED,          ctx->yucacl_head_blocked      );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_SLOT_FIRST_INSERT,  ctx->yucacl_first_insert   );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_SLOT_FIRST_SCHEDULE, ctx->yucacl_first_schedule );
  FD_MHIST_COPY    ( PACK, YUCACL_RX_TO_FIRST_OUTCOME_NANOS,   ctx->yucacl_rx_to_first_outcome  );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_BATCH_WAIT_DURATION_NANOS,   ctx->yucacl_wait_ns              );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_HEAD_CONFLICT,               ctx->yucacl_head_conflict        );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_OVERTAKE,                    ctx->yucacl_overtake             );
  FD_MHIST_COPY    ( PACK, YUCACL_FIRST_SCHEDULE_DELAY_NANOS, ctx->yucacl_first_schedule_delay );
  FD_MHIST_COPY    ( PACK, YUCACL_WINDOW_FIRST_SCHEDULE_DELAY_NANOS, ctx->yucacl_window_first_schedule_delay );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_BATCH,         ctx->yucacl_batch         );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_BATCH_DROPPED, ctx->yucacl_dropped       );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_LOCAL_HELD,    ctx->yucacl_local_held    );
  FD_MHIST_COPY    ( PACK, YUCACL_LOCAL_LEAD_NANOS, ctx->yucacl_local_lead   );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_CRANK_BUILDER, ctx->yucacl_crank_builder );
  FD_MCNT_ENUM_COPY( PACK, YUCACL_BLOCK_ENGINE_BUNDLE, fd_pack_yucacl_be_bundle_metrics( ctx->pack ) );
  FD_MCNT_SET      ( PACK, YUCACL_RESULT_DROPPED, ctx->yucacl_result_dropped );
  FD_MGAUGE_SET    ( PACK, YUCACL_PENDING_BATCHES, pack_tile_yucacl_pending_cnt( ctx ) );
}

/* The yucacl scratch, after the upstream allocations, empty without the
   yucacl tile.  pack_tile_yucacl_scratch_new lays it out from scratch
   and returns its size. */

static inline ulong
pack_tile_yucacl_work_max( fd_topo_tile_t const * tile ) {
  return tile->pack.yucacl_enabled ? fd_ulong_min( tile->pack.max_pending_transactions, PACK_YUCACL_WORK_MAX ) : 0UL;
}

static inline ulong
pack_tile_yucacl_scratch_footprint( ulong                  l,
                                    fd_topo_tile_t const * tile ) {
  ulong work_max = pack_tile_yucacl_work_max( tile );
  if( FD_LIKELY( !work_max ) ) return l;
  l = FD_LAYOUT_APPEND( l, pack_yucacl_work_pool_align(),  pack_yucacl_work_pool_footprint( work_max ) );
  l = FD_LAYOUT_APPEND( l, pack_yucacl_work_dlist_align(), pack_yucacl_work_dlist_footprint() );
  l = FD_LAYOUT_APPEND( l, pack_yucacl_work_dlist_align(), pack_yucacl_work_dlist_footprint() );
  l = FD_LAYOUT_APPEND( l, alignof(pack_yucacl_sig_ele_t), work_max*FD_PACK_MAX_TXN_PER_BUNDLE*sizeof(pack_yucacl_sig_ele_t) );
  l = FD_LAYOUT_APPEND( l, pack_yucacl_sig_map_align(),    pack_yucacl_sig_map_footprint( pack_yucacl_sig_map_chain_cnt_est( work_max*FD_PACK_MAX_TXN_PER_BUNDLE ) ) );
  l = FD_LAYOUT_APPEND( l, alignof(fd_yucacl_result_t),    2UL*work_max*sizeof(fd_yucacl_result_t) );
  return l;
}

static ulong
pack_tile_yucacl_scratch_new( fd_pack_ctx_t *        ctx,
                              fd_topo_tile_t const * tile,
                              ulong                  scratch,
                              ulong                  seed ) {
  FD_SCRATCH_ALLOC_INIT( l, scratch );
  ctx->yucacl_work_max  = pack_tile_yucacl_work_max( tile );
  ctx->yucacl_work      = NULL;
  ctx->yucacl_pending   = NULL;
  ctx->yucacl_scheduled = NULL;
  ctx->yucacl_sig_pool  = NULL;
  ctx->yucacl_sig_map   = NULL;
  ctx->yucacl_result    = NULL;
  if( FD_LIKELY( !ctx->yucacl_work_max ) ) return FD_SCRATCH_ALLOC_FINI( l, 1UL )-scratch;
  ctx->yucacl_work      = pack_yucacl_work_pool_join( pack_yucacl_work_pool_new( FD_SCRATCH_ALLOC_APPEND( l, pack_yucacl_work_pool_align(), pack_yucacl_work_pool_footprint( ctx->yucacl_work_max ) ),
                                                                                 ctx->yucacl_work_max ) );
  ctx->yucacl_pending   = pack_yucacl_work_dlist_join( pack_yucacl_work_dlist_new( FD_SCRATCH_ALLOC_APPEND( l, pack_yucacl_work_dlist_align(), pack_yucacl_work_dlist_footprint() ) ) );
  ctx->yucacl_scheduled = pack_yucacl_work_dlist_join( pack_yucacl_work_dlist_new( FD_SCRATCH_ALLOC_APPEND( l, pack_yucacl_work_dlist_align(), pack_yucacl_work_dlist_footprint() ) ) );
  if( FD_UNLIKELY( !ctx->yucacl_work || !ctx->yucacl_pending || !ctx->yucacl_scheduled ) ) FD_LOG_ERR(( "pack yucacl work index init failed" ));
  for( ulong i=0UL; i<ctx->yucacl_work_max; i++ ) ctx->yucacl_work[ i ].indexed_mask = 0; /* none indexed: insert_work checks it */
  ctx->yucacl_sig_pool = FD_SCRATCH_ALLOC_APPEND( l, alignof(pack_yucacl_sig_ele_t), ctx->yucacl_work_max*FD_PACK_MAX_TXN_PER_BUNDLE*sizeof(pack_yucacl_sig_ele_t) );
  ulong chain_cnt = pack_yucacl_sig_map_chain_cnt_est( ctx->yucacl_work_max*FD_PACK_MAX_TXN_PER_BUNDLE );
  ctx->yucacl_sig_map = pack_yucacl_sig_map_join( pack_yucacl_sig_map_new( FD_SCRATCH_ALLOC_APPEND( l, pack_yucacl_sig_map_align(), pack_yucacl_sig_map_footprint( chain_cnt ) ),
                                                                           chain_cnt, seed ) );
  if( FD_UNLIKELY( !ctx->yucacl_sig_map ) ) FD_LOG_ERR(( "pack_yucacl_sig_map_new failed" ));
  ctx->yucacl_result   = FD_SCRATCH_ALLOC_APPEND( l, alignof(fd_yucacl_result_t),    2UL*ctx->yucacl_work_max*sizeof(fd_yucacl_result_t) );
  return FD_SCRATCH_ALLOC_FINI( l, 1UL )-scratch;
}

/* pack_tile_yucacl_metrics_init sets up the metrics' state */

static void
pack_tile_yucacl_metrics_init( fd_pack_ctx_t * ctx ) {
  ctx->yucacl_last_finished_slot = ULONG_MAX;
  ctx->yucacl_next_leader_reset_slot = 0UL;
  ctx->yucacl_next_leader_slot   = ULONG_MAX;
  ctx->yucacl_next_leader_ns     = 0L;
  ctx->yucacl_held_outside_sampled    = 0UL;
  ctx->yucacl_became_leader_ns   = 0L;
  ctx->yucacl_first_insert_ns    = 0L;
  ctx->yucacl_first_schedule_ns  = 0L;
  ctx->yucacl_in_window          = 0;
  ctx->yucacl_deferred_slot      = ULONG_MAX;
  ctx->yucacl_takeover_deferred  = 0UL;
  memset( ctx->yucacl_reclaim,        0, sizeof(ctx->yucacl_reclaim)        );
  memset( ctx->yucacl_abandoned,      0, sizeof(ctx->yucacl_abandoned)      );
  memset( ctx->yucacl_head_blocked,      0, sizeof(ctx->yucacl_head_blocked)      );
  ctx->yucacl_dnf_held           = ULONG_MAX;
  ctx->yucacl_head_idx           = ULONG_MAX;
  memset( ctx->yucacl_wait_ns,        0, sizeof(ctx->yucacl_wait_ns)        );
  memset( ctx->yucacl_head_conflict,  0, sizeof(ctx->yucacl_head_conflict)  );
  memset( ctx->yucacl_overtake,       0, sizeof(ctx->yucacl_overtake)       );
  ctx->yucacl_overtake_due            = 0;
  ctx->yucacl_overtake_idle           = 0UL;
  ctx->yucacl_overtake_tried          = 0;
  memset( ctx->yucacl_first_insert,   0, sizeof(ctx->yucacl_first_insert)   );
  memset( ctx->yucacl_first_schedule, 0, sizeof(ctx->yucacl_first_schedule) );
  FD_TEST( fd_histf_join( fd_histf_new( ctx->yucacl_local_lead,           FD_MHIST_MIN( PACK, YUCACL_LOCAL_LEAD_NANOS ),
                                                                          FD_MHIST_MAX( PACK, YUCACL_LOCAL_LEAD_NANOS ) ) ) );
  FD_TEST( fd_histf_join( fd_histf_new( ctx->yucacl_rx_to_first_outcome,  FD_MHIST_MIN( PACK, YUCACL_RX_TO_FIRST_OUTCOME_NANOS ),
                                                                          FD_MHIST_MAX( PACK, YUCACL_RX_TO_FIRST_OUTCOME_NANOS ) ) ) );
  FD_TEST( fd_histf_join( fd_histf_new( ctx->yucacl_first_schedule_delay, FD_MHIST_MIN( PACK, YUCACL_FIRST_SCHEDULE_DELAY_NANOS ),
                                                                          FD_MHIST_MAX( PACK, YUCACL_FIRST_SCHEDULE_DELAY_NANOS ) ) ) );
  FD_TEST( fd_histf_join( fd_histf_new( ctx->yucacl_window_first_schedule_delay, FD_MHIST_MIN( PACK, YUCACL_WINDOW_FIRST_SCHEDULE_DELAY_NANOS ),
                                                                                 FD_MHIST_MAX( PACK, YUCACL_WINDOW_FIRST_SCHEDULE_DELAY_NANOS ) ) ) );
}

/* pack_tile_yucacl_init: the out link and shared objects, after the
   scratch.  The yucacl tile is all or nothing: the pack_yucacl link,
   the status word, the generation and the scratch. */

static void
pack_tile_yucacl_init( fd_pack_ctx_t *        ctx,
                       fd_topo_t const *      topo,
                       fd_topo_tile_t const * tile ) {
  ctx->yucacl_out                     = (fd_pack_out_ctx_t){ .out_idx = fd_topo_find_tile_out_link( topo, tile, "pack_yucacl", 0UL ) };
  ctx->yucacl_last_leader_state       = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX };
  ctx->yucacl_leader_state_next_ticks = 0L;
  ctx->yucacl_status                  = NULL;
  ctx->yucacl_gen                     = NULL;
  ctx->yucacl_fee                     = NULL;
  ctx->yucacl_out_cons                = NULL;
  ctx->yucacl_ord                     = 0U; /* the yucacl tile expects 0 first */
  ctx->yucacl_ownership_gen           = 0;
  ctx->yucacl_override                = 0;
  ctx->yucacl_min_slot                = 0UL;
  ctx->yucacl_reclaim_until           = 0UL;
  memset( ctx->yucacl_batch_seen, 0, sizeof(ctx->yucacl_batch_seen) );
  ctx->yucacl_ib_associated           = 0;
  ctx->yucacl_identity_mismatch_cnt   = 0UL;
  ctx->yucacl_dnf_idle_ns             = 0L;
  ctx->yucacl_fee_valid_until         = 0L;
  ctx->yucacl_crank_seq               = 0UL;
  ctx->yucacl_crank_ok_seq            = ULONG_MAX;
  ctx->yucacl_work_cnt                = 0UL;
  ctx->yucacl_scheduled_cnt           = 0UL;
  ctx->yucacl_result_head             = 0UL;
  ctx->yucacl_result_cnt              = 0UL;
  ctx->yucacl_result_dropped          = 0UL;
  ctx->yucacl_slot_due                = 0;
  ctx->yucacl_slot_out                = (fd_pack_out_ctx_t){ .out_idx = ULONG_MAX };
  memset( ctx->yucacl_slot,      0, sizeof(ctx->yucacl_slot)      );
  memset( ctx->yucacl_slot_base, 0, sizeof(ctx->yucacl_slot_base) );
  ctx->yucacl_evicted_cnt             = fd_pack_bundle_evicted_cnt( ctx->pack );
  memset( ctx->yucacl_cur,           0, sizeof(ctx->yucacl_cur)           );
  memset( ctx->yucacl_fee_meta,      0, sizeof(ctx->yucacl_fee_meta)      );
  memset( ctx->yucacl_batch,         0, sizeof(ctx->yucacl_batch)         );
  memset( ctx->yucacl_dropped,       0, sizeof(ctx->yucacl_dropped)       );
  memset( ctx->yucacl_local_held,    0, sizeof(ctx->yucacl_local_held)    );
  memset( ctx->yucacl_crank_builder, 0, sizeof(ctx->yucacl_crank_builder) );
  pack_tile_yucacl_metrics_init( ctx );
  FD_TEST( (ctx->yucacl_out.out_idx!=ULONG_MAX)==!!ctx->yucacl_work_max );
  if( ctx->yucacl_out.out_idx==ULONG_MAX ) return;

  fd_topo_link_t const * link = &topo->links[ tile->out_link_id[ ctx->yucacl_out.out_idx ] ];
  ctx->yucacl_out.mem    = topo->workspaces[ topo->objs[ link->dcache_obj_id ].wksp_id ].wksp;
  ctx->yucacl_out.chunk0 = fd_dcache_compact_chunk0( ctx->yucacl_out.mem, link->dcache );
  ctx->yucacl_out.wmark  = fd_dcache_compact_wmark ( ctx->yucacl_out.mem, link->dcache, link->mtu );
  ctx->yucacl_out.chunk  = ctx->yucacl_out.chunk0;

  fd_pack_out_ctx_t * slot_out = &ctx->yucacl_slot_out;
  FD_STATIC_ASSERT( sizeof("yucacl_slot")<=sizeof(((fd_topo_link_t *)0)->name), yucacl_slot_link_name );
  slot_out->out_idx = fd_topo_find_tile_out_link( topo, tile, "yucacl_slot", 0UL );
  FD_TEST( slot_out->out_idx!=ULONG_MAX );
  link = &topo->links[ tile->out_link_id[ slot_out->out_idx ] ];
  FD_TEST( link->mtu==sizeof(fd_yucacl_slot_t) );
  slot_out->mem    = topo->workspaces[ topo->objs[ link->dcache_obj_id ].wksp_id ].wksp;
  slot_out->chunk0 = fd_dcache_compact_chunk0( slot_out->mem, link->dcache );
  slot_out->wmark  = fd_dcache_compact_wmark ( slot_out->mem, link->dcache, link->mtu );
  slot_out->chunk  = slot_out->chunk0;

  ulong status_obj_id = fd_pod_query_ulong( topo->props, "yucacl_status", ULONG_MAX );
  ulong gen_obj_id    = fd_pod_query_ulong( topo->props, "yucacl_gen",    ULONG_MAX );
  FD_TEST( status_obj_id!=ULONG_MAX && gen_obj_id!=ULONG_MAX );
  ctx->yucacl_status = fd_fseq_join( fd_topo_obj_laddr( topo, status_obj_id ) );
  ctx->yucacl_gen    = fd_fseq_join( fd_topo_obj_laddr( topo, gen_obj_id    ) );
  FD_TEST( ctx->yucacl_status && ctx->yucacl_gen );

  ulong yucacl_idx = fd_topo_find_tile( topo, "yucacl", 0UL );
  FD_TEST( yucacl_idx!=ULONG_MAX );
  fd_topo_tile_t const * yucacl = &topo->tiles[ yucacl_idx ];
  ulong in_idx = fd_topo_find_tile_in_link( topo, yucacl, "pack_yucacl", 0UL );
  FD_TEST( in_idx!=ULONG_MAX );
  ctx->yucacl_out_cons = fd_fseq_join( fd_topo_obj_laddr( topo, yucacl->in_link_fseq_obj_id[ in_idx ] ) );
  FD_TEST( ctx->yucacl_out_cons );
  ulong gen_state = fd_fseq_query( ctx->yucacl_gen );
  ctx->yucacl_ownership_gen = gen_state==ULONG_MAX ? (ushort)0 : (ushort)(gen_state>>1);

  ulong fee_obj_id = fd_pod_query_ulong( topo->props, "yucacl_fee", ULONG_MAX );
  if( FD_LIKELY( fee_obj_id!=ULONG_MAX ) ) ctx->yucacl_fee = fd_fseq_app_laddr_const( fd_fseq_join( fd_topo_obj_laddr( topo, fee_obj_id ) ) );
}
