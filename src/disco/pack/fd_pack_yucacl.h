#ifndef HEADER_fd_src_disco_pack_fd_pack_yucacl_h
#define HEADER_fd_src_disco_pack_fd_pack_yucacl_h

/* The Yuca client mode of the fd_pack API.  Included at the end of
   fd_pack.h and implemented in fd_pack_yucacl.c, which fd_pack.c includes.

   A Yuca batch (its transactions' source_tpu is
   FD_TXN_M_TPU_SOURCE_YUCA) goes into pack as a bundle, whatever its
   size, so that the batches keep the builder's order (pending bundles
   are FIFO) and an atomic one runs whole or not at all.  None is ever
   deferred: one that does not fit the block stays at the head
   (fd_pack_yucacl_does_not_fit), so no later batch runs before it.
   Only past a head that waits for an account in use does a later batch
   run, one that shares no account with those before it
   (fd_pack_yucacl_peek_overtake).  A batch that is
   not atomic is one transaction and leaves pack without
   FD_TXN_P_FLAGS_BUNDLE, so execle runs it as an ordinary microblock.
   Its expires_at is ignored and its durable nonce not checked: the
   execution bank decides whether its blockhash or nonce is still good
   (Jito's 37c09c1c3).  Nor is it ever one of upstream's pre-rotation
   bundles (fd_pack_set_rotation_end_ns), whenever it arrives: a batch
   at its slot's tail is one like the others. */

#include "fd_pack.h"
#include "../fd_txn_m.h"

FD_PROTOTYPES_BEGIN

/* fd_pack_insert_bundle_fini's initializer_bundle is one of
   FD_PACK_IB_TYPE_*.  An initializer is next only for its own (normal
   or Yuca-only) scheduling mode: Yuca-only scheduling applies the
   initializer state machine to the first Yuca batch or Yuca
   initializer, and normal scheduling skips a Yuca initializer. */

#define FD_PACK_IB_TYPE_NONE   (0)
#define FD_PACK_IB_TYPE_NORMAL (1)
#define FD_PACK_IB_TYPE_YUCACL (2)

/* fd_pack_insert_bundle_reject_txn_idx returns the index of the
   transaction that made the last fd_pack_insert_bundle_fini refuse its
   bundle, or ULONG_MAX if it took the bundle or refused it for a reason
   of the whole bundle. */

FD_FN_PURE ulong fd_pack_insert_bundle_reject_txn_idx( fd_pack_t const * pack );

/* fd_pack_peek_bundle_candidate returns the first whole bundle the next
   schedule of the mode would consider (with yuca_only, Yuca
   batches and the Yuca initializer; without, any bundle but the
   Yuca initializer, a Yuca batch too, which only a
   YUCA_READY schedule takes), deferred ones skipped, or NULL.  A read-only view: *bundle_hint receives an
   opaque value with which the next schedule takes this very candidate
   without walking pending bundles again (ULONG_MAX with none).  The
   pointer and hint expire at any change to pack (insert, schedule,
   delete, expire, rebate, end or clear block, initializer state). */

fd_txn_e_t const * fd_pack_peek_bundle_candidate( fd_pack_t const * pack,
                                                  int               yuca_only,
                                                  ulong *           bundle_hint );

/* fd_pack_contains_initializer_bundle returns 1 if the next pending
   bundle is the initializer of the mode with signature sig0. */

int fd_pack_contains_initializer_bundle( fd_pack_t const *        pack,
                                         fd_ed25519_sig_t const * sig0,
                                         int                      yuca_only );

/* More FD_PACK_SCHEDULE_* flags.  YUCA_ONLY: the builder builds the
   block, so normal transactions are not scheduled and only Yuca
   batches are among bundles.  YUCA_SINGLE, like
   BUNDLE, lets the call schedule a bundle, but only a one transaction
   Yuca batch that is not an initializer; with BUNDLE too, it keeps
   BUNDLE's eligibility (a secondary execle takes the FIFO head
   whatever its size), and a capacity failure of the Yuca initializer
   then spends nothing of its deferral budget (only execle 0's attempts
   defer it).  YUCA_READY: the caller checked that the
   hinted candidate may run in this slot; without it no Yuca batch or
   Yuca initializer is scheduled, and it holds only with a live hint
   of the mode. */

#define FD_PACK_SCHEDULE_YUCA_ONLY    8
#define FD_PACK_SCHEDULE_YUCA_SINGLE 16
#define FD_PACK_SCHEDULE_YUCA_READY  32

/* fd_pack_schedule_next_microblock_with_bundle_hint is
   fd_pack_schedule_next_microblock with the candidate of
   fd_pack_peek_bundle_candidate (ULONG_MAX for none, which also drops
   YUCA_READY). */

ulong
fd_pack_schedule_next_microblock_with_bundle_hint( fd_pack_t *  pack,
                                                   ulong        total_cus,
                                                   ulong        bank_tile,
                                                   int          schedule_flags,
                                                   ulong        bundle_hint,
                                                   fd_txn_e_t * out );

/* fd_pack_yucacl_does_not_fit returns why the last schedule could not
   fit the ready Yuca batch at the head into the block, one of
   FD_PACK_YUCACL_DNF_*, with the index of its member that did not fit
   in *txn_idx (0 when the block had no room for any microblock);
   FD_PACK_YUCACL_DNF_NONE (*txn_idx untouched) if that schedule did not
   fail so (it scheduled, had no ready batch, or the batch conflicts
   with one in flight).  Such a batch is not deferred:
   it stays the head until it fits or is deleted.  Upstream defers a
   bundle that does not fit and, after FD_PACK_SKIP_CNT tries, passes
   over it for the rest of the block. */

#define FD_PACK_YUCACL_DNF_NONE       (0)
#define FD_PACK_YUCACL_DNF_CU         (1) /* the block's cost limit */
#define FD_PACK_YUCACL_DNF_MICROBLOCK (2) /* the block's microblock limit, which no rebate gives back */
#define FD_PACK_YUCACL_DNF_BYTES      (3) /* the block's data bytes */
#define FD_PACK_YUCACL_DNF_ALLOC      (4) /* the block's allocated account data */
#define FD_PACK_YUCACL_DNF_WRITE_COST (5) /* an account's write cost limit */

/* fd_pack_yucacl_head_conflicts returns 1 if the last schedule tried
   the bundle at the head and found it conflicting with work in flight
   (an account in use), else 0. */

int fd_pack_yucacl_head_conflicts( fd_pack_t const * pack );

/* fd_pack_yucacl_peek_overtake looks, after a Yuca-only schedule that
   found the batch at the head conflicting with work in flight
   (fd_pack_yucacl_head_conflicts), for a later Yuca batch that may run
   now, ahead of every batch before it.  Such a batch

   - shares no account with a batch before it that either of them
     writes (compared account by account, not by pack's bitsets, which
     miss a conflict once their bits run out), so the block is the same
     whichever of them runs first;
   - is one fd_pack_try_schedule_bundle takes now: no account in use by
     work in flight that either writes, and within the block's limits;
   - leaves the block room for every batch before it (cost, microblocks,
     data bytes, allocated data): none of them fails for the room it
     took.  It writes no account of theirs, so their write cost limits
     are untouched.

   It looks at the first FD_PACK_YUCACL_OVERTAKE_BATCH_MAX batches behind
   the head, fewer if those it passed use more than
   FD_PACK_YUCACL_OVERTAKE_ACCT_MAX accounts between them, and stops at
   the first bundle that is not a Yuca batch.  Returns the first such
   batch's leading transaction, with the hint that makes the next
   Yuca-only schedule take it (as fd_pack_peek_bundle_candidate's), or
   NULL (*bundle_hint ULONG_MAX) if there is none, or the Yuca
   initializer is at the head.  It changes nothing in pack.  It repeats
   fd_pack_try_schedule_bundle's checks: a change upstream to those has
   to be made here too (test_overtake covers each check, and the tile
   counts a batch pack then refuses, YucaclOvertake). */

#define FD_PACK_YUCACL_OVERTAKE_BATCH_MAX (8UL)
#define FD_PACK_YUCACL_OVERTAKE_ACCT_MAX  (512UL) /* at most a full bundle_temp_map's half */

fd_txn_e_t const * fd_pack_yucacl_peek_overtake( fd_pack_t * pack,
                                                 ulong *     bundle_hint );

int fd_pack_yucacl_does_not_fit( fd_pack_t const * pack,
                                 ulong *           txn_idx );

/* fd_pack_contains_yucacl_bundle returns 1 if pack holds, pending, the
   Yuca batch whose first transaction has signature sig0 (with
   match_identity, also of seq_id and scheduler_gen).  An unrelated
   transaction, or a later member of a batch, with that signature does
   not count. */

int fd_pack_contains_yucacl_bundle( fd_pack_t const *        pack,
                                    fd_ed25519_sig_t const * sig0,
                                    uint                     seq_id,
                                    ushort                   scheduler_gen,
                                    int                      match_identity );

/* fd_pack_delete_yucacl_bundle deletes the pending Yuca batches led
   by sig0 of exactly seq_id and scheduler_gen, and returns the number of
   transactions deleted. */

ulong fd_pack_delete_yucacl_bundle( fd_pack_t *              pack,
                                    fd_ed25519_sig_t const * sig0,
                                    uint                     seq_id,
                                    ushort                   scheduler_gen );

/* fd_pack_set_yucacl_owned tells pack whether the Yuca builder owns
   the block.  While it does, a bundle that is neither a Yuca batch
   nor an initializer (a Block Engine bundle) is kept: inserted as usual
   but behind every Yuca batch, whenever either came, never a
   candidate of Yuca-only scheduling, and FIFO among the kept ones;
   one that arrives past the rotation's end too, never a pre-rotation
   bundle, and Yuca-only scheduling never falls back to those.  A Yuca
   batch that finds pack's bundle cap full deletes the newest kept
   bundles to make room.  Once the builder no longer owns the block the
   kept bundles are stock ones again, ahead of every bundle that comes
   later.  Pack starts not owned.  Invalidates bundle hints. */

void fd_pack_set_yucacl_owned( fd_pack_t * pack,
                               int         owned );

/* fd_pack_delete_non_yucacl_bundles deletes every pending bundle that
   is neither a Yuca batch nor an initializer, i.e. the Block Engine
   bundles, and every pre-rotation bundle, as jito-solana clears them
   when its builder takes the block.  Returns the number of
   transactions deleted.  An explicit delete:
   fd_pack_bundle_evicted_cnt does not move. */

ulong fd_pack_delete_non_yucacl_bundles( fd_pack_t * pack );

/* fd_pack_yucacl_be_bundle_metrics returns pack's Block Engine bundle
   counts around ownership, indexed by FD_METRICS_ENUM_YUCACL_BLOCK_ENGINE_BUNDLE_V_*_IDX,
   never reset. */

FD_FN_PURE ulong const * fd_pack_yucacl_be_bundle_metrics( fd_pack_t const * pack );

/* FD_PACK_KEPT_BUNDLE_IDX0 is the first bundle ordinal of the kept
   bundles (fd_pack_yucacl.c) */

#define FD_PACK_KEPT_BUNDLE_IDX0 (156861UL)

/* fd_pack_bundle_evicted_cnt counts the bundles pack evicted on its own
   (to make room for an insert, or a replaced initializer), never reset.
   Pack does not say which: a caller tracking Yuca batches checks
   them again (fd_pack_contains_yucacl_bundle) when it moves. */

#define FD_PACK_BUNDLE_EVICTED_CNT_OFF 80

FD_FN_PURE static inline ulong
fd_pack_bundle_evicted_cnt( fd_pack_t const * pack ) {
  return *((ulong const *)((uchar const *)pack + FD_PACK_BUNDLE_EVICTED_CNT_OFF));
}

FD_PROTOTYPES_END

#endif /* HEADER_fd_src_disco_pack_fd_pack_yucacl_h */
