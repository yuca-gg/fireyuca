/* The Yuca client mode of fd_pack (fd_pack_yucacl.h): the hooks
   fd_pack.c calls, the candidate and its hint, and the lookup and
   deletion of Yuca batches.  Included once by fd_pack.c after the
   bundle ordinal macros. */

FD_STATIC_ASSERT( offsetof(fd_txn_e_t,alt_accts)+sizeof(((fd_txn_e_t *)0)->alt_accts)==sizeof(fd_txn_e_t), fd_txn_e_alt_accts_last );
FD_STATIC_ASSERT( offsetof(fd_pack_t, bundle_evicted_cnt)==FD_PACK_BUNDLE_EVICTED_CNT_OFF, bundle_evicted_cnt_off );

/* Bundle ordinals while the builder owns the block.  Pending bundles
   go out by ordinal, lowest first (the comment above BUNDLE_N in
   fd_pack.c).  A kept bundle (fd_pack_set_yucacl_owned) takes its
   ordinal from a band of its own, [FD_PACK_KEPT_BUNDLE_IDX0,BUNDLE_N],
   above every other bundle's: it sorts behind every Yuca batch,
   whenever either came, and the kept ones keep their own order.  So
   Yuca-only scheduling stops at the first kept bundle instead of
   walking them (fd_pack_bundle_candidate).  At the hand-back the other
   ordinals go on past the kept band: the kept bundles go first, FIFO as
   stock, and [FD_PACK_KEPT_BUNDLE_IDX0,kept_bundle_idx) still names
   them, for ScheduledAfterHandback, until pending bundles go empty or
   their ordinals are rebased. */

FD_STATIC_ASSERT( FD_PACK_KEPT_BUNDLE_IDX0+USHORT_MAX+1UL<=BUNDLE_N, kept_bundle_band );

FD_FN_PURE ulong const * fd_pack_yucacl_be_bundle_metrics( fd_pack_t const * pack ) { return pack->yucacl_be_bundle; }

/* fd_pack_yucacl_evict_kept deletes the newest kept bundles until a
   bundle of txn_cnt transactions fits under the bundle cap, or none is
   left.  Returns the number of transactions deleted. */

static ulong
fd_pack_yucacl_evict_kept( fd_pack_t * pack,
                           ulong       txn_cnt ) {
  ulong cnt = 0UL;
  while( treap_ele_cnt( pack->pending_bundles )+txn_cnt>pack->pack_depth/2UL ) {
    treap_fwd_iter_t iter = treap_fwd_iter_init( pack->pending_bundles, pack->pool );
    if( FD_UNLIKELY( treap_fwd_iter_done( iter ) ) ) break;
    fd_pack_ord_txn_t * last = treap_fwd_iter_ele( iter, pack->pool );
    if( RC_TO_REL_BUNDLE_IDX( last->rewards, last->compute_est )<FD_PACK_KEPT_BUNDLE_IDX0 ) break;
    cnt += delete_transaction( pack, last, 1, 0 );
    pack->yucacl_be_bundle[ FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_EVICTED_FOR_BATCH_IDX ]++;
  }
  return cnt;
}

/* Called by fd_pack_insert_bundle_fini before it checks the bundle cap
   and validates the bundle.  A Yuca batch never expires in pack:
   its slot retires it (fd_pack_tile_yucacl.c), the execution bank its
   blockhash.  While the builder owns the block, a batch makes room
   under the bundle cap from the kept bundles (counted in *delete_cnt),
   even one that then fails validation.  Returns whether it is a
   Yuca batch or initializer. */

static inline int
fd_pack_yucacl_insert_bundle_prepare( fd_pack_t *          pack,
                                      fd_txn_e_t * const * bundle,
                                      ulong                txn_cnt,
                                      int                  initializer_bundle,
                                      ulong              * expires_at,
                                      ulong              * delete_cnt ) {
  int is_yucacl = initializer_bundle==FD_PACK_IB_TYPE_YUCACL || bundle[ 0 ]->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA;
  if( FD_UNLIKELY( is_yucacl ) ) {
    *expires_at = ULONG_MAX;
    if( FD_UNLIKELY( pack->yucacl_owned && !initializer_bundle ) ) *delete_cnt += fd_pack_yucacl_evict_kept( pack, txn_cnt );
  }
  return is_yucacl;
}

/* fd_pack_rebase_bundle_ordinals reclaims ordinals before an insert
   past the ordinals of its band (BUNDLE_N, or the kept band while the
   builder owns the block), where upstream starts over at 1 and breaks
   the FIFO order: the builder's batches stream in without pending
   bundles ever going empty (Jito's fba185dc0).  Pending transactions
   bound the number of bundles, so the bundles get descending ordinals
   from that count, kept ones from FD_PACK_KEPT_BUNDLE_IDX0 plus it
   while the builder owns the block (else they join the others), keeping
   their order and their members', 0 left to the initializer.  Forward
   iteration visits each bundle's last member first: the insertion's
   priority recurrence applies as is.  Treap iteration follows links,
   which the rewrite leaves alone. */

static void
fd_pack_rebase_bundle_ordinals( fd_pack_t * pack ) {
  int   bands        = pack->yucacl_owned;
  ulong ordinal      = treap_ele_cnt( pack->pending_bundles );
  ulong kept_ordinal = FD_PACK_KEPT_BUNDLE_IDX0+ordinal;
  FD_TEST( ordinal<=USHORT_MAX ); /* Pool indices are ushorts: both bands fit */
  pack->relative_bundle_idx = ordinal+1UL;
  pack->kept_bundle_idx     = fd_ulong_if( bands, kept_ordinal+1UL, FD_PACK_KEPT_BUNDLE_IDX0 );
  ulong old_ordinal = ULONG_MAX;
  ulong prev_reward = 0UL;
  ulong prev_cost   = 0UL;
  for( treap_fwd_iter_t iter=treap_fwd_iter_init( pack->pending_bundles, pack->pool );
       !treap_fwd_iter_done( iter ); iter=treap_fwd_iter_next( iter, pack->pool ) ) {
    fd_pack_ord_txn_t * cur = treap_fwd_iter_ele( iter, pack->pool );
    ulong group = RC_TO_REL_BUNDLE_IDX( cur->rewards, cur->compute_est );
    if( group!=old_ordinal ) {
      old_ordinal = group;
      ulong idx;
      if( FD_UNLIKELY( cur->txn->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE ) ) idx = 0UL;
      else if( bands & (group>=FD_PACK_KEPT_BUNDLE_IDX0)                     ) idx = kept_ordinal--;
      else                                                                     idx = ordinal--;
      prev_reward = BUNDLE_L_PRIME*(BUNDLE_N-idx)-1UL;
      prev_cost   = 1UL<<32;
    }
    cur->rewards = (uint)(((ulong)cur->compute_est*(prev_reward+1UL)+prev_cost-1UL)/prev_cost);
    prev_reward  = cur->rewards;
    prev_cost    = cur->compute_est;
  }
}

/* fd_pack_yucacl_next_bundle_idx returns the ordinal of the bundle
   fd_pack_insert_bundle_fini inserts and takes it, rebasing first if
   its band is used up (fd_pack_rebase_bundle_ordinals). */

static inline ulong
fd_pack_yucacl_next_bundle_idx( fd_pack_t * pack,
                                int         initializer_bundle,
                                int         is_yucacl ) {
  if( FD_UNLIKELY( initializer_bundle ) ) {
    pack->initializer_bundle_yucacl = initializer_bundle==FD_PACK_IB_TYPE_YUCACL;
    return 0UL;
  }
  if( FD_UNLIKELY( !treap_ele_cnt( pack->pending_bundles ) ) ) pack->kept_bundle_idx = FD_PACK_KEPT_BUNDLE_IDX0;
  if( FD_UNLIKELY( pack->yucacl_owned && !is_yucacl ) ) {
    if( FD_UNLIKELY( pack->kept_bundle_idx>BUNDLE_N ) ) fd_pack_rebase_bundle_ordinals( pack );
    pack->yucacl_be_bundle[ FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_KEPT_IDX ]++;
    return pack->kept_bundle_idx++;
  }
  ulong last = fd_ulong_if( pack->yucacl_owned, FD_PACK_KEPT_BUNDLE_IDX0-1UL, BUNDLE_N );
  if( FD_UNLIKELY( pack->relative_bundle_idx>last ) ) fd_pack_rebase_bundle_ordinals( pack );
  return pack->relative_bundle_idx++;
}

/* fd_pack_yucacl_bundle_scheduled counts a kept bundle scheduled, which
   only stock scheduling does */

static inline void
fd_pack_yucacl_bundle_scheduled( fd_pack_t * pack,
                                 ulong       bundle_idx ) {
  pack->yucacl_be_bundle[ FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_SCHEDULED_AFTER_HANDBACK_IDX ] +=
      (ulong)( bundle_idx-FD_PACK_KEPT_BUNDLE_IDX0 < pack->kept_bundle_idx-FD_PACK_KEPT_BUNDLE_IDX0 );
}

void
fd_pack_set_yucacl_owned( fd_pack_t * pack,
                          int         owned ) {
  owned = !!owned;
  if( FD_UNLIKELY( owned==pack->yucacl_owned ) ) return;
  fd_pack_invalidate_bundle_hint( pack );
  if( owned ) {
    /* Every ordinal below the kept band, a band left to the kept ones */
    fd_pack_rebase_bundle_ordinals( pack );
  } else if( pack->kept_bundle_idx>FD_PACK_KEPT_BUNDLE_IDX0 ) {
    pack->relative_bundle_idx = fd_ulong_max( pack->relative_bundle_idx, pack->kept_bundle_idx );
  }
  pack->yucacl_owned = owned;
}

ulong
fd_pack_delete_non_yucacl_bundles( fd_pack_t * pack ) {
  fd_pack_invalidate_bundle_hint( pack );
  fd_pack_ord_txn_t * pool = pack->pool;
  ulong cnt = 0UL;
  treap_fwd_iter_t iter = treap_fwd_iter_init( pack->pending_bundles, pool );
  while( !treap_fwd_iter_done( iter ) ) {
    fd_pack_ord_txn_t * cur = treap_fwd_iter_ele( iter, pool );
    ulong bundle_idx = RC_TO_REL_BUNDLE_IDX( cur->rewards, cur->compute_est );
    /* Step past the whole bundle before deleting it.  Iteration links
       are explicit, so deletion leaves the iterator to the next bundle
       valid. */
    do {
      iter = treap_fwd_iter_next( iter, pool );
    } while( !treap_fwd_iter_done( iter ) &&
             RC_TO_REL_BUNDLE_IDX( pool[ iter ].rewards, pool[ iter ].compute_est )==bundle_idx );
    if( FD_LIKELY( cur->txn->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA ||
                   (cur->txn->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE) ) ) continue;
    cnt += delete_transaction( pack, cur, 1, 0 );
    pack->yucacl_be_bundle[ FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_DELETED_AT_TAKEOVER_IDX ]++;
  }
  /* Upstream's pre-rotation bundles too: one bundle a treap, and only
     Block Engine bundles (fd_pack_insert_bundle_fini keeps Yuca batches,
     initializers and bundles that come while the builder owns the
     block out of them) */
  for( ulong i=0UL; i<FD_PACK_PRE_ROTATION_BUNDLE_CAPACITY; i++ ) {
    treap_t * treap = pack->pre_rotation_bundles[ i ].treap;
    if( FD_LIKELY( !treap_ele_cnt( treap ) ) ) continue;
    cnt += delete_transaction( pack, treap_fwd_iter_ele( treap_fwd_iter_init( treap, pool ), pool ), 1, 0 );
    pack->yucacl_be_bundle[ FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_DELETED_AT_TAKEOVER_IDX ]++;
  }
  return cnt;
}

/* A batch that is not atomic leaves pack as an ordinary transaction */

static inline void
fd_pack_yucacl_copy_out( fd_txn_e_t       * out,
                         fd_txn_e_t const * txne ) {
  out->yucacl = txne->yucacl;
  if( !out->yucacl.revert_on_error ) out->txnp->flags &= ~FD_TXN_P_FLAGS_BUNDLE;
}

/* fd_pack_bundle_candidate returns the first whole bundle of the mode,
   counting into *skipped_txn_cnt the deferred transactions it passed. */

static inline __attribute__((always_inline)) treap_rev_iter_t
fd_pack_bundle_candidate( fd_pack_t const * pack,
                          int               yuca_only,
                          ulong *           skipped_txn_cnt ) {
  fd_pack_ord_txn_t * pool = pack->pool;
  treap_rev_iter_t    iter = treap_rev_iter_init( pack->pending_bundles, pool );

  while( !treap_rev_iter_done( iter ) ) {
    fd_pack_ord_txn_t * cur = treap_rev_iter_ele( iter, pool );
    /* Deferral marks every member of a bundle alike: as upstream, skip
       deferred transactions one at a time */
    if( FD_UNLIKELY( cur->skip==pack->compressed_slot_number ) ) {
      (*skipped_txn_cnt)++;
      iter = treap_rev_iter_next( iter, pool );
      continue;
    }
    int is_ib      = !!(cur->txn->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE);
    /* Stock never takes a Yuca batch: one for a later slot can wait in
       pack while pack packs a slot of its own (a slot taken back,
       fd_pack_tile_yucacl.c) */
    int mode_match = is_ib ? pack->initializer_bundle_yucacl==!!yuca_only
                           : (cur->txn->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA)==!!yuca_only;
    if( FD_LIKELY( mode_match ) ) return iter;

    /* Never return an iterator into the middle of a bundle.  Behind a
       kept bundle there are only kept bundles. */
    ulong bundle_idx = RC_TO_REL_BUNDLE_IDX( cur->rewards, cur->compute_est );
    if( FD_UNLIKELY( (!!yuca_only) & pack->yucacl_owned & (bundle_idx>=FD_PACK_KEPT_BUNDLE_IDX0) ) ) return (treap_rev_iter_t)treap_idx_null();
    do {
      if( FD_UNLIKELY( cur->skip==pack->compressed_slot_number ) ) (*skipped_txn_cnt)++;
      iter = treap_rev_iter_next( iter, pool );
      if( FD_UNLIKELY( treap_rev_iter_done( iter ) ) ) return iter;
      cur = treap_rev_iter_ele( iter, pool );
    } while( RC_TO_REL_BUNDLE_IDX( cur->rewards, cur->compute_est )==bundle_idx );
  }
  return iter;
}

/* fd_pack_yucacl_first_bundle returns the hinted, or else the first,
   candidate for fd_pack_try_schedule_bundle, and counts the deferred
   transactions passed to reach it. */

static inline __attribute__((always_inline)) treap_rev_iter_t
fd_pack_yucacl_first_bundle( fd_pack_t * pack,
                             int         schedule_flags,
                             ulong       bundle_hint ) {
  ulong skipped_txn_cnt = 0UL;
  treap_rev_iter_t iter;
  if( FD_UNLIKELY( bundle_hint!=ULONG_MAX ) ) {
    skipped_txn_cnt = (bundle_hint>>16) & USHORT_MAX;
    iter = (treap_rev_iter_t)(bundle_hint & USHORT_MAX);
  } else {
    iter = fd_pack_bundle_candidate( pack, !!(schedule_flags & FD_PACK_SCHEDULE_YUCA_ONLY), &skipped_txn_cnt );
  }
  pack->sched_results[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_V_WRITE_COST_DEFERRED_IDX ] += skipped_txn_cnt;
  return iter;
}

/* fd_pack_yucacl_bundle_eligible returns whether schedule_flags permit
   scheduling the bundle led by txn0. */

static inline __attribute__((always_inline)) int
fd_pack_yucacl_bundle_eligible( fd_pack_t const * pack,
                                int               schedule_flags,
                                treap_rev_iter_t  txn0,
                                int               is_ib,
                                ulong             bundle_idx ) {
  fd_pack_ord_txn_t const * lead = treap_rev_iter_ele_const( txn0, pack->pool );
  int is_yucacl = is_ib ? pack->initializer_bundle_yucacl : lead->txn->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA;
  if( FD_UNLIKELY( is_yucacl && !(schedule_flags & FD_PACK_SCHEDULE_YUCA_READY) ) ) return 0;
  if( FD_LIKELY( schedule_flags & FD_PACK_SCHEDULE_BUNDLE ) ) return 1;
  if( FD_UNLIKELY( !is_yucacl || is_ib ) ) return 0; /* YUCA_SINGLE alone */
  treap_rev_iter_t next = treap_rev_iter_next( txn0, pack->pool );
  if( FD_LIKELY( !treap_rev_iter_done( next ) ) ) {
    fd_pack_ord_txn_t const * successor = treap_rev_iter_ele_const( next, pack->pool );
    if( FD_UNLIKELY( RC_TO_REL_BUNDLE_IDX( successor->rewards, successor->compute_est )==bundle_idx ) ) return 0;
  }
  return 1;
}

/* fd_pack_yucacl_may_defer: whether a capacity failure (reason, one of
   FD_PACK_YUCACL_DNF_*, at member txn_idx) spends the deferral budget of
   the bundle txn0 leads: only execle 0's (BUNDLE without YUCA_SINGLE),
   and never a Yuca batch's, whose failure is kept instead for
   fd_pack_yucacl_does_not_fit. */

static inline int
fd_pack_yucacl_may_defer( fd_pack_t *               pack,
                          int                       schedule_flags,
                          fd_pack_ord_txn_t const * txn0,
                          int                       is_ib,
                          int                       reason,
                          ulong                     txn_idx ) {
  if( FD_UNLIKELY( !is_ib && txn0->txn->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA ) ) {
    pack->yucacl_dnf         = reason;
    pack->yucacl_dnf_txn_idx = txn_idx;
    return 0;
  }
  return (schedule_flags & (FD_PACK_SCHEDULE_BUNDLE|FD_PACK_SCHEDULE_YUCA_SINGLE))==FD_PACK_SCHEDULE_BUNDLE;
}

/* fd_pack_yucacl_no_room: the schedule found no room in the block for
   any microblock (reason) before it tried its candidate.  Kept for
   fd_pack_yucacl_does_not_fit if that is a ready Yuca batch (READY
   survives only with a live hint, fd_pack_yucacl_take_bundle_hint). */

static inline void
fd_pack_yucacl_no_room( fd_pack_t * pack,
                        int         schedule_flags,
                        ulong       bundle_hint,
                        int         reason ) {
  if( FD_LIKELY( !(schedule_flags & FD_PACK_SCHEDULE_YUCA_READY) ) ) return;
  fd_pack_ord_txn_t const * lead = pack->pool + (bundle_hint & USHORT_MAX);
  if( FD_UNLIKELY( (lead->txn->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE) || lead->txn->source_tpu!=FD_TXN_M_TPU_SOURCE_YUCA ) ) return;
  pack->yucacl_dnf         = reason;
  pack->yucacl_dnf_txn_idx = 0UL;
}

int fd_pack_yucacl_head_conflicts( fd_pack_t const * pack ) { return pack->yucacl_conflict; }

int
fd_pack_yucacl_does_not_fit( fd_pack_t const * pack,
                             ulong *           txn_idx ) {
  if( FD_LIKELY( pack->yucacl_dnf!=FD_PACK_YUCACL_DNF_NONE ) ) *txn_idx = pack->yucacl_dnf_txn_idx;
  return pack->yucacl_dnf;
}

/* fd_pack_yucacl_take_bundle_hint, at the start of a schedule, keeps the
   hint only if it is of this pack state and mode (dropping READY
   otherwise: readiness never moves to another candidate), then ends
   its lifetime.  Yuca-only scheduling schedules no normal
   transaction.  Forgets the last
   schedule's fd_pack_yucacl_does_not_fit and
   fd_pack_yucacl_head_conflicts. */

static inline __attribute__((always_inline)) void
fd_pack_yucacl_take_bundle_hint( fd_pack_t * pack,
                                 ulong     * bundle_hint,
                                 int       * schedule_flags ) {
  int hint_valid = *bundle_hint!=ULONG_MAX &&
                   (*bundle_hint & ~((1UL<<33)-1UL))==pack->bundle_hint_generation &&
                   ((*bundle_hint>>32)&1UL)==(ulong)!!(*schedule_flags & FD_PACK_SCHEDULE_YUCA_ONLY) &&
                   (*bundle_hint & USHORT_MAX)<trp_pool_max( pack->pool );
  if( FD_UNLIKELY( !hint_valid ) ) {
    *bundle_hint     = ULONG_MAX;
    *schedule_flags &= ~FD_PACK_SCHEDULE_YUCA_READY;
  }
  fd_pack_invalidate_bundle_hint( pack );
  pack->yucacl_dnf      = FD_PACK_YUCACL_DNF_NONE;
  pack->yucacl_conflict = 0;
  *schedule_flags &= ~fd_int_if( *schedule_flags & FD_PACK_SCHEDULE_YUCA_ONLY, FD_PACK_SCHEDULE_TXN, 0 );
}

fd_txn_e_t const *
fd_pack_peek_bundle_candidate( fd_pack_t const * pack,
                               int               yuca_only,
                               ulong *           bundle_hint ) {
  *bundle_hint = ULONG_MAX;
  ulong skipped = 0UL;
  treap_rev_iter_t _cur = fd_pack_bundle_candidate( pack, yuca_only, &skipped );
  if( FD_UNLIKELY( treap_rev_iter_done( _cur ) ) ) return NULL;

  /* Pool indices and the skipped count each fit in a ushort.  Bit 32
     binds the hint to the mode, the bits above to its lifetime. */
  *bundle_hint = (ulong)_cur | (skipped<<16) | ((ulong)!!yuca_only<<32) | pack->bundle_hint_generation;
  return treap_rev_iter_ele( _cur, pack->pool )->txn_e;
}

ulong fd_pack_insert_bundle_reject_txn_idx( fd_pack_t const * pack ) { return pack->reject_txn_idx; }

int
fd_pack_contains_initializer_bundle( fd_pack_t const *        pack,
                                     fd_ed25519_sig_t const * sig0,
                                     int                      yuca_only ) {
  treap_rev_iter_t iter = treap_rev_iter_init( pack->pending_bundles, pack->pool );
  if( FD_UNLIKELY( treap_rev_iter_done( iter ) ) ) return 0;
  fd_txn_p_t const * txn = treap_rev_iter_ele( iter, pack->pool )->txn;
  return !!(txn->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE) &&
         pack->initializer_bundle_yucacl==!!yuca_only &&
         !memcmp( fd_txn_get_signatures( TXN(txn), txn->payload ), sig0, sizeof(fd_ed25519_sig_t) );
}

/* The scheduler body is fd_pack.c's, instantiated twice so the unhinted
   one folds the hint away */

static inline __attribute__((always_inline)) ulong
fd_pack_schedule_next_microblock_impl_bundle_hint( fd_pack_t * pack, ulong total_cus, ulong bank_tile, int schedule_flags,
                                                   ulong bundle_hint, fd_txn_e_t * out );

ulong
fd_pack_schedule_next_microblock_with_bundle_hint( fd_pack_t *  pack,
                                                   ulong        total_cus,
                                                   ulong        bank_tile,
                                                   int          schedule_flags,
                                                   ulong        bundle_hint,
                                                   fd_txn_e_t * out ) {
  return fd_pack_schedule_next_microblock_impl_bundle_hint( pack, total_cus, bank_tile, schedule_flags, bundle_hint, out );
}

ulong
fd_pack_schedule_next_microblock( fd_pack_t *  pack,
                                  ulong        total_cus,
                                  ulong        bank_tile,
                                  int          schedule_flags,
                                  fd_txn_e_t * out ) {
  return fd_pack_schedule_next_microblock_impl_bundle_hint( pack, total_cus, bank_tile, schedule_flags, ULONG_MAX, out );
}

/* fd_pack_find_yucacl_bundle returns the pool index of the leading
   transaction of the pending Yuca batch led by sig0 (of seq_id and
   scheduler_gen with match_identity), or ULONG_MAX.  sig2txn is a
   multimap: the signature may also be an unrelated transaction's or a
   later member's of another batch. */

static ulong
fd_pack_find_yucacl_bundle( fd_pack_t const *        pack,
                            fd_ed25519_sig_t const * sig0,
                            uint                     seq_id,
                            ushort                   scheduler_gen,
                            int                      match_identity ) {
  fd_txn_e_t query_e;
  TXN(query_e.txnp)->signature_off = 0U; /* sig2txn reads only the signature */
  fd_memcpy( query_e.txnp[0].payload, sig0, FD_TXN_SIGNATURE_SZ );
  for( ulong idx = sig2txn_idx_query_const( pack->signature_map, &query_e, ULONG_MAX, pack->pool );
       idx!=ULONG_MAX; idx = sig2txn_idx_next_const( idx, ULONG_MAX, pack->pool ) ) {
    fd_pack_ord_txn_t const * ord = pack->pool + idx;
    if( FD_LIKELY( ord->root==FD_ORD_TXN_ROOT_PENDING_BUNDLE &&
                   ord->txn->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA &&
                   ord->txn_e->yucacl.batch_idx==0U &&
                   ( !match_identity ||
                     ( ord->txn_e->yucacl.seq_id==seq_id &&
                       ord->txn_e->yucacl.scheduler_gen==scheduler_gen ) ) ) ) return idx;
  }
  return ULONG_MAX;
}

int
fd_pack_contains_yucacl_bundle( fd_pack_t const *        pack,
                                fd_ed25519_sig_t const * sig0,
                                uint                     seq_id,
                                ushort                   scheduler_gen,
                                int                      match_identity ) {
  return fd_pack_find_yucacl_bundle( pack, sig0, seq_id, scheduler_gen, match_identity )!=ULONG_MAX;
}

ulong
fd_pack_delete_yucacl_bundle( fd_pack_t *              pack,
                              fd_ed25519_sig_t const * sig0,
                              uint                     seq_id,
                              ushort                   scheduler_gen ) {
  fd_pack_invalidate_bundle_hint( pack );
  ulong cnt = 0UL;
  for(;;) {
    ulong idx = fd_pack_find_yucacl_bundle( pack, sig0, seq_id, scheduler_gen, 1 );
    if( FD_LIKELY( idx==ULONG_MAX ) ) return cnt;
    cnt += delete_transaction( pack, pack->pool+idx, 1, 1 );
  }
}

/* The lookahead of fd_pack_yucacl_peek_overtake keeps in
   bundle_temp_map the accounts of the batches it passed: an entry is
   an account one of them uses, ref_cnt set if one of them writes it.
   fd_pack_yucacl_overtake_mark adds a member's.
   fd_pack_yucacl_overtake_blocked returns 1 if a member of a batch of
   bundle_cost cost units in all may not run now, ahead of those: it
   writes an account one of them uses or reads one that one of them
   writes, or fd_pack_try_schedule_bundle would refuse it for an
   account in use by work in flight or over its write cost limit
   (checked with the whole batch's cost on each account it writes: the
   safe side). */

static void
fd_pack_yucacl_overtake_mark( fd_pack_t *               pack,
                              fd_pack_ord_txn_t const * cur,
                              fd_pack_addr_use_t **     inserted,
                              ulong *                   inserted_cnt ) {
  fd_txn_t const *       txn     = TXN(cur->txn);
  fd_acct_addr_t const * accts   = fd_txn_get_acct_addrs( txn, cur->txn->payload );
  fd_acct_addr_t const * alt_adj = cur->txn_e->alt_accts - fd_txn_account_cnt( txn, FD_TXN_ACCT_CAT_IMM );
  for( int writable=1; writable>=0; writable-- ) {
    for( fd_txn_acct_iter_t iter=fd_txn_acct_iter_init( txn, writable ? FD_TXN_ACCT_CAT_WRITABLE : FD_TXN_ACCT_CAT_READONLY );
         iter!=fd_txn_acct_iter_end(); iter=fd_txn_acct_iter_next( iter ) ) {
      fd_acct_addr_t acct = *ACCT_ITER_TO_PTR( iter );
      if( !writable && fd_pack_unwritable_contains( &acct ) ) continue;
      fd_pack_addr_use_t * use = acct_uses_query( pack->bundle_temp_map, acct, NULL );
      if( !use ) {
        use    = acct_uses_insert( pack->bundle_temp_map, acct );
        use->_ = 0UL;
        inserted[ (*inserted_cnt)++ ] = use;
      }
      if( writable ) use->ref_cnt = 1;
    }
  }
}

static int
fd_pack_yucacl_overtake_blocked( fd_pack_t *               pack,
                                 fd_pack_ord_txn_t const * cur,
                                 ulong                     bundle_cost ) {
  fd_pack_addr_use_t     null_use[1]   = {{{{ 0 }}, { 0 }}};
  fd_pack_wcost_ele_t    null_wcost[1] = { 0 };
  fd_txn_t const *       txn     = TXN(cur->txn);
  fd_acct_addr_t const * accts   = fd_txn_get_acct_addrs( txn, cur->txn->payload );
  fd_acct_addr_t const * alt_adj = cur->txn_e->alt_accts - fd_txn_account_cnt( txn, FD_TXN_ACCT_CAT_IMM );
  for( int writable=1; writable>=0; writable-- ) {
    for( fd_txn_acct_iter_t iter=fd_txn_acct_iter_init( txn, writable ? FD_TXN_ACCT_CAT_WRITABLE : FD_TXN_ACCT_CAT_READONLY );
         iter!=fd_txn_acct_iter_end(); iter=fd_txn_acct_iter_next( iter ) ) {
      fd_acct_addr_t acct = *ACCT_ITER_TO_PTR( iter );
      if( !writable && fd_pack_unwritable_contains( &acct ) ) continue;
      fd_pack_addr_use_t const * use = acct_uses_query( pack->bundle_temp_map, acct, NULL );
      if( FD_UNLIKELY( use && ( writable || use->ref_cnt ) ) ) return 1;
      ulong in_use = acct_uses_query( pack->acct_in_use, acct, null_use )->in_use_by;
      if( FD_UNLIKELY( writable ? !!in_use : !!(in_use & FD_PACK_IN_USE_WRITABLE) ) ) return 1;
      if( writable ) {
        ulong current_cost = wcost_map_ele_query_const( pack->writer_costs, &acct, null_wcost, pack->writers )->total_cost;
        if( FD_UNLIKELY( current_cost+bundle_cost>pack->lim->max_write_cost_per_acct ) ) return 1;
      }
    }
  }
  return 0;
}

fd_txn_e_t const *
fd_pack_yucacl_peek_overtake( fd_pack_t * pack,
                              ulong *     bundle_hint ) {
  *bundle_hint = ULONG_MAX;
  fd_pack_ord_txn_t * pool    = pack->pool;
  ulong               skipped = 0UL;
  treap_rev_iter_t    iter    = fd_pack_bundle_candidate( pack, 1, &skipped );
  if( FD_UNLIKELY( treap_rev_iter_done( iter ) ) ) return NULL;

  fd_pack_addr_use_t * inserted[ FD_PACK_YUCACL_OVERTAKE_ACCT_MAX ];
  ulong inserted_cnt = 0UL;

  /* The block's room left once every batch passed has run */
  ulong cu_limit         = pack->lim->max_cost_per_block           - pack->cumulative_block_cost;
  ulong byte_limit       = pack->lim->max_data_bytes_per_block     - pack->data_bytes_consumed;
  ulong microblock_limit = pack->lim->max_microblocks_per_block    - pack->microblock_cnt;
  ulong alloc_limit      = pack->lim->max_allocated_data_per_block - pack->alloc_consumed;

  fd_txn_e_t const * found = NULL;
  for( ulong k=0UL; k<=FD_PACK_YUCACL_OVERTAKE_BATCH_MAX && !treap_rev_iter_done( iter ); k++ ) {
    fd_pack_ord_txn_t const * lead = pool+iter;
    /* The Yuca initializer runs before any batch; behind the batches
       are the kept bundles, never a candidate */
    if( FD_UNLIKELY( lead->txn->source_tpu!=FD_TXN_M_TPU_SOURCE_YUCA || (lead->txn->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE) ) ) break;

    ulong bundle_idx = RC_TO_REL_BUNDLE_IDX( lead->rewards, lead->compute_est );
    ulong cu = 0UL, bytes = 0UL, alloc = 0UL, txn_cnt = 0UL, acct_cnt = 0UL;
    int   blocked = !k; /* the head: the schedule just refused it */
    treap_rev_iter_t end = iter;
    for( ; !treap_rev_iter_done( end ) && RC_TO_REL_BUNDLE_IDX( pool[ end ].rewards, pool[ end ].compute_est )==bundle_idx;
         end=treap_rev_iter_next( end, pool ) ) {
      fd_pack_ord_txn_t const * cur = pool+end;
      cu       += cur->compute_est;
      bytes    += cur->txn->payload_sz+MICROBLOCK_DATA_OVERHEAD;
      alloc    += cur->txn->pack_alloc;
      txn_cnt  += 1UL;
      acct_cnt += fd_txn_account_cnt( TXN(cur->txn), FD_TXN_ACCT_CAT_ALL );
      blocked  |= !FD_PACK_BITSET_INTERSECT4_EMPTY( pack->bitset_rw_in_use, pack->bitset_w_in_use, cur->w_bitset, cur->rw_bitset );
    }
    blocked |= (cu>cu_limit) | (txn_cnt>microblock_limit) | (bytes>byte_limit) | (alloc>alloc_limit);
    for( treap_rev_iter_t it=iter; !blocked && it!=end; it=treap_rev_iter_next( it, pool ) ) {
      blocked = fd_pack_yucacl_overtake_blocked( pack, pool+it, cu );
    }
    if( !blocked ) {
      found        = lead->txn_e;
      *bundle_hint = (ulong)iter | (1UL<<32) | pack->bundle_hint_generation;
      break;
    }

    /* It stays ahead: its accounts and its room in the block are its
       own, if the lookahead can still hold them */
    if( FD_UNLIKELY( inserted_cnt+acct_cnt>FD_PACK_YUCACL_OVERTAKE_ACCT_MAX ) ) break;
    for( treap_rev_iter_t it=iter; it!=end; it=treap_rev_iter_next( it, pool ) ) {
      fd_pack_yucacl_overtake_mark( pack, pool+it, inserted, &inserted_cnt );
    }
    cu_limit         = fd_ulong_sat_sub( cu_limit,         cu      );
    byte_limit       = fd_ulong_sat_sub( byte_limit,       bytes   );
    microblock_limit = fd_ulong_sat_sub( microblock_limit, txn_cnt );
    alloc_limit      = fd_ulong_sat_sub( alloc_limit,      alloc   );
    iter = end;
  }

  /* Removed last first, as fd_pack_try_schedule_bundle clears it */
  for( ulong i=0UL; i<inserted_cnt; i++ ) acct_uses_remove( pack->bundle_temp_map, inserted[ inserted_cnt-i-1UL ] );
  FD_TEST( acct_uses_key_cnt( pack->bundle_temp_map )==0UL );
  return found;
}
