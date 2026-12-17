#ifndef HEADER_fd_src_disco_yucacl_fd_yucacl_h
#define HEADER_fd_src_disco_yucacl_fd_yucacl_h

/* What other tiles hand the yucacl tile, and what it hands them.
   While a session with a builder is active, that builder's config (its
   GetBuilderConfig answer) drives what gossip advertises as this
   validator's TPU (yucacl_gossip) and where the shred tiles also send
   this validator's shreds (yucacl_shred); the bundle tile tees the Jito
   bundles to the yucacl tile (bundle_yucacl), which forwards them to
   the active builder. */

#include "../../ballet/txn/fd_txn.h"
#include "../../util/net/fd_net_headers.h"
#include "../../tango/fseq/fd_fseq.h"

/* FD_YUCACL_HOLD_SLOTS_AHEAD: as a leader slot ends, pack keeps a
   batch for a later slot at most this many slots after it, and runs it
   in its slot (pack_tile_yucacl_kept_past_slot_end): a leader window.
   The yucacl tile announces it to the builders (the AuthProof's
   holds_later_slot_batches), so the two change together. */

#define FD_YUCACL_HOLD_SLOTS_AHEAD (4UL)

/* FD_YUCACL_FWD_LEAD_SLOTS: the yucacl tile forwards the leader's own
   transactions to the builder from replay naming this validator's next
   leader slot at most this many slots ahead, as a stock Agave leader
   holds them from then (HOLD_TRANSACTIONS_SLOT_OFFSET).  Pack counts
   those it keeps from then as before the leader window
   (pack_tile_yucacl_local_phase). */

#define FD_YUCACL_FWD_LEAD_SLOTS (20UL)

/* fd_yucacl_leader_state_t is a frag of pack_yucacl: pack's snapshot
   of the leader slot it is packing, published at once on a new slot
   and otherwise at most every 5 ms, only when something changed
   (fd_pack_tile_yucacl.c).  The yucacl tile sends the latest one to
   the builder as a LeaderState, its tick 0: an Alpenglow block has no
   tick but the alpentick that ends it.  owned and ownership_gen say
   whom pack packs the slot for: the slot is the active builder's only
   if pack opened it in client mode, in the ownership generation the
   yucacl tile is in (fd_yucacl_client_leader_state). */

struct fd_yucacl_leader_state {
  ulong  slot;
  long   slot_end_ns;              /* wallclock when pack stops packing the slot, 0 if unknown */
  uint   slot_cu_budget_remaining; /* the slot's cost limit less the block's cost so far */
  uchar  has_parent;               /* parent_slot and parent_block_id are set */
  uchar  owned;                    /* pack packs the slot in client mode (OVERRIDE_ACTIVE when it opened the slot, not given back since) */
  ushort ownership_gen;            /* the ownership generation pack is in */
  ulong  parent_slot;
  uchar  parent_block_id[ 32 ];    /* sent only when not all zero */
};

typedef struct fd_yucacl_leader_state fd_yucacl_leader_state_t;

FD_STATIC_ASSERT( sizeof(fd_yucacl_leader_state_t)==64UL, fd_yucacl_leader_state_t );

FD_FN_PURE static inline int
fd_yucacl_leader_state_eq( fd_yucacl_leader_state_t const * a,
                           fd_yucacl_leader_state_t const * b ) {
  return a->slot                    ==b->slot                     &&
         a->slot_end_ns             ==b->slot_end_ns              &&
         a->slot_cu_budget_remaining==b->slot_cu_budget_remaining &&
         a->has_parent              ==b->has_parent               &&
         a->owned                   ==b->owned                    &&
         a->ownership_gen           ==b->ownership_gen            &&
         a->parent_slot             ==b->parent_slot              &&
         fd_memeq( a->parent_block_id, b->parent_block_id, 32UL );
}

/* fd_yucacl_gossip_t is a frag of yucacl_gossip: the TPU gossip
   advertises.  tpu and tpu_fwd (network byte order) are the builder's
   base TPU sockets: gossip advertises them as TPU and TPU forwards, and
   the QUIC sockets at their ports+6.  All zero: this validator's own
   TPU, as gossip advertised it at boot. */

struct fd_yucacl_gossip {
  fd_ip4_port_t tpu;
  fd_ip4_port_t tpu_fwd;
};

typedef struct fd_yucacl_gossip fd_yucacl_gossip_t;

/* fd_yucacl_shred_t is a frag of yucacl_shred: the active builder's
   shred receivers (network byte order), none while no session is
   active. */

#define FD_YUCACL_SHRED_SOCK_MAX (32UL)

struct fd_yucacl_shred {
  ulong         cnt;
  fd_ip4_port_t sock[ FD_YUCACL_SHRED_SOCK_MAX ];
};

typedef struct fd_yucacl_shred fd_yucacl_shred_t;

/* fd_yucacl_bundle_t is a frag of bundle_yucacl: one Jito bundle from
   the block engine, packets in execution order.  bundle_id is the
   bundle tile's, commission and commission_pubkey the block engine's
   block builder (GetBlockBuilderFeeInfo), forwarded as they are.
   rx_ns is when the bundle tile received it (wallclock), and
   be_rx_delay_us the block engine's send timestamp of its message to
   then, saturated, as the bundle tile samples it into
   MessageRxDelayNanos: the ForwardedBundle's hold_us and
   be_rx_delay_us. */

#define FD_YUCACL_BUNDLE_TXN_MAX (5UL)

struct fd_yucacl_bundle {
  ulong bundle_id;
  ulong txn_cnt;
  uchar commission;
  uchar commission_pubkey[ 32 ];
  uint  be_rx_delay_us;
  long  rx_ns;
  struct {
    ulong payload_sz;
    uchar payload[ FD_TXN_MTU ];
  } txn[ FD_YUCACL_BUNDLE_TXN_MAX ];
};

typedef struct fd_yucacl_bundle fd_yucacl_bundle_t;

/* The status word (an fseq): who owns the block.
   The yucacl tile sets OVERRIDE_ACTIVE while its active builder builds
   the block (pack then schedules only the builder's batches and its
   own tip crank, from the next leader slot it opens: a slot it
   opened with the block its own stays so), and RELEASING with it while
   it gives the block
   back: the builder no longer builds, but pack has not yet retired its
   pending work.  Only the yucacl tile writes it, pack reads it. */

#define FD_YUCACL_STATUS_OVERRIDE_ACTIVE   (1UL<<0)
#define FD_YUCACL_STATUS_RELEASING         (1UL<<2)

/* fd_yucacl_status_query reads the status word.  The topology creates
   it as an fseq at ULONG_MAX and the yucacl tile zeroes it at boot:
   until then nobody owns the block. */

static inline ulong
fd_yucacl_status_query( ulong const * status ) {
  ulong s = fd_fseq_query( status );
  return s==ULONG_MAX ? 0UL : s;
}

/* The ownership generation (an fseq): gen<<1, with the
   low bit set while the yucacl tile asks pack to retire the pending
   work of the generations before gen; pack clears it once it did.  The
   yucacl tile stamps gen on every transaction it hands to pack. */

/* FD_YUCACL_TXN_MAX is the most transactions in a builder's batch, as
   in a bundle (FD_PACK_MAX_TXN_PER_BUNDLE). */

#define FD_YUCACL_TXN_MAX (5UL)

/* fd_yucacl_result_t is what became of one of the builder's batches:
   built by the yucacl tile (refused, no room), pack (refused at insert, not scheduled before the slot
   ended, a member failed upstream), execle (executed: committed or
   failed) and motor (POH_TIMEOUT for a committed batch whose block it
   no longer produces), and sent to
   the session it came from as an AtomicTxnBatchResult.  The yucacl tile
   encodes it (fd_yucacl_client.c): Committed with one
   TransactionCommittedResult per transaction when execution_success,
   else NotCommitted with, in order, the deserialization error, the
   scheduling error, a sanitize failure, the first transaction error
   other than COMMIT_CANCELLED (POH_TIMEOUT if every member of a batch of
   several was cancelled), or GenericInvalid. */

#define FD_YUCACL_SCHED_ERR_NONE (USHORT_MAX) /* else a yuca_types_SchedulingError */

#define FD_YUCACL_BATCH_ERR_NONE  (0U)
#define FD_YUCACL_BATCH_ERR_DESER (1U) /* refused before execution: deser_index and deser_reason */

struct fd_yucacl_result {
  uint   seq_id;
  ushort scheduler_gen;          /* the session the batch came from */
  ushort queue_us;               /* the batch's arrival to pack's first decision on it (below), 0 not measured */
  ulong  slot;                   /* the slot it executed in, else its max_schedule_slot */
  uchar  txn_cnt;                /* transactions in the batch, the per transaction fields below are [0,txn_cnt) */
  uchar  execution_success;      /* committed (whole, for an atomic batch) */
  ushort scheduling_error;       /* FD_YUCACL_SCHED_ERR_NONE or a yuca_types_SchedulingError */
  uchar  transaction_err      [ FD_YUCACL_TXN_MAX ]; /* yuca_types_TransactionErrorReason, 0 (ACCOUNT_IN_USE) also when none: see transaction_err_cnt */
  uchar  transaction_err_cnt;    /* transactions with an error, 0 if none */
  ushort not_ready_us;           /* the part of queue_us at the head of pack's queue, held by something not its own (below) */
  uint   consumed_cus         [ FD_YUCACL_TXN_MAX ]; /* execution CUs, 0 if it never executed */
  ulong  feepayer_balance     [ FD_YUCACL_TXN_MAX ]; /* lamports after it, for a committed result */
  uint   loaded_accounts_data_size[ FD_YUCACL_TXN_MAX ];
  uchar  sanitize_success     [ FD_YUCACL_TXN_MAX ];
  uchar  batch_err;              /* FD_YUCACL_BATCH_ERR_* */
  uchar  deser_index;
  uchar  deser_reason;           /* yuca_types_DeserializationErrorReason */
  uint   ord;                    /* the leader's answer number (below) */
  ushort head_us;                /* the part of queue_us at the head, blocked by itself (below) */
};

typedef struct fd_yucacl_result fd_yucacl_result_t;

/* ord numbers the answers the leader decides, in the order it decides
   them: pack gives one to each result it publishes, and to each batch it
   schedules before it publishes the microblock (execle and motor carry
   it to the batch's answer).  The yucacl tile forwards a COMMITTED only
   once it read every smaller number, so a builder never sees a batch
   committed before the answer of one decided earlier (fd_yucacl_order.c).
   A 32-bit count compared as fd_seq does; ord fits the padding: the
   result's size is the same as without it.

   queue_us is the microseconds from the batch's arrival (the stamp
   leader_residence_us counts from) to pack's first decision on it:
   scheduled, or answered without running.  Pack sets it on the results
   it builds and on the batch it schedules (execle and motor carry it to
   the answer); the yucacl tile's own answers leave it 0.  Saturated at
   USHORT_MAX, past any slot.  It fits the padding after scheduler_gen.

   not_ready_us and head_us are two parts of queue_us, for a batch pack
   timed at the head of its pending queue, saturated as queue_us is and
   carried as it is.  not_ready_us: nothing of the batch could be
   scheduled for a reason that is not its own (the slot not open, an
   earlier answer not published, the tip crank pending, no execle idle;
   the NotReady and ExecleBusy parts of YucaclBatchWaitDurationNanos).
   head_us: it was blocked by itself (a conflict with work in flight, or
   not fitting the block while cost in flight could make room; the
   Conflict and DoesNotFit parts).  The rest of queue_us is the pipeline
   and the time behind other batches.  The result's size is two chunks
   of a link, as it was without them. */

FD_STATIC_ASSERT( sizeof(fd_yucacl_result_t)==128UL, yucacl_result_size );

/* fd_yucacl_fee_t is the block builder the Jito block engine last
   reported (GetBlockBuilderFeeInfo), which pack names when it cranks the
   tips for the Yuca builder's batches, as a stock Jito validator
   does for a block engine bundle.  The
   bundle tile writes it, pack reads it; it lives in the application
   region of an fseq (fd_fseq_app_laddr), zero at creation.
   valid_until is the bundle client's deadline for the report: as in the
   bundle client, only when it is due for a refresh, the last report
   stays in use until the next replaces it.  seq is a seqlock: 0 never
   written, odd a write in progress. */

struct fd_yucacl_fee {
  ulong seq;
  uchar pubkey[ 32 ];
  ulong commission; /* percent, in [0,100] */
  long  valid_until;
};

typedef struct fd_yucacl_fee fd_yucacl_fee_t;

FD_STATIC_ASSERT( sizeof(fd_yucacl_fee_t)<=FD_FSEQ_APP_FOOTPRINT, yucacl_fee_fits_fseq_app );

static inline void
fd_yucacl_fee_write( fd_yucacl_fee_t * fee,
                     uchar const       pubkey[ 32 ],
                     ulong             commission,
                     long              valid_until ) {
  ulong seq = FD_VOLATILE_CONST( fee->seq );
  FD_VOLATILE( fee->seq ) = seq|1UL;
  FD_COMPILER_MFENCE();
  for( ulong i=0UL; i<32UL; i++ ) FD_VOLATILE( fee->pubkey[ i ] ) = pubkey[ i ];
  FD_VOLATILE( fee->commission  ) = commission;
  FD_VOLATILE( fee->valid_until ) = valid_until;
  FD_COMPILER_MFENCE();
  FD_VOLATILE( fee->seq ) = (seq|1UL)+1UL;
}

/* fd_yucacl_fee_read copies the last report out and returns 1, or
   returns 0 and leaves them as they were if there is none or the
   writer kept tearing the read: a caller keeping them keeps its last
   consistent copy. */

static inline int
fd_yucacl_fee_read( fd_yucacl_fee_t const * fee,
                    uchar                   pubkey[ 32 ],
                    ulong *                 commission,
                    long *                  valid_until ) {
  for( ulong attempt=0UL; attempt<8UL; attempt++ ) {
    ulong seq0 = FD_VOLATILE_CONST( fee->seq );
    if( FD_UNLIKELY( !seq0 ) ) return 0;
    if( FD_UNLIKELY( seq0&1UL ) ) continue;
    FD_COMPILER_MFENCE();
    uchar pk[ 32 ];
    for( ulong i=0UL; i<32UL; i++ ) pk[ i ] = FD_VOLATILE_CONST( fee->pubkey[ i ] );
    ulong c  = FD_VOLATILE_CONST( fee->commission  );
    long  vu = FD_VOLATILE_CONST( fee->valid_until );
    FD_COMPILER_MFENCE();
    if( FD_UNLIKELY( FD_VOLATILE_CONST( fee->seq )!=seq0 ) ) continue;
    fd_memcpy( pubkey, pk, 32UL );
    *commission  = c;
    *valid_until = vu;
    return 1;
  }
  return 0;
}

/* yucacl_verify, the builder's transactions to verify:0: as deep as
   the tile's queue, a burst of 8 whole batches */

#define FD_YUCACL_VERIFY_DEPTH (1024UL)
#define FD_YUCACL_VERIFY_BURST (8UL*FD_YUCACL_TXN_MAX)

/* FD_YUCACL_RESULT_DEPTH is the depth of the result links (pack_yucacl,
   execle_yucacl, poh_yucacl) and of executed_txn.  The yucacl tile reads
   the result links unreliably, so it never holds pack, execle or motor
   back; this absorbs a stall of about a second at peak result rates. */

#define FD_YUCACL_RESULT_DEPTH (16384UL)

/* Sigs of pack_yucacl frags: a leader state, or a result.  A result
   frag, on any result link, has sig FD_YUCACL_RESULT_SIG: bit 0 set,
   bit 1 if it is a COMMITTED, the scheduler_gen of the session it
   answers in bits 16-31 and its ord in bits 32-63, so the yucacl tile
   knows whose result it is, and where it goes in the leader's order,
   before it reads it (before_frag). */

#define FD_YUCACL_PACK_SIG_LEADER_STATE (0UL)
#define FD_YUCACL_PACK_SIG_RESULT       (1UL)

/* fd_yucacl_slot_t is the frag of yucacl_slot: what pack counted
   for leader slot slot.  local_held and the signatures are of the
   slot, from pack opening it to its end; the batches' counts (batch,
   wait_ns, head_conflict) are since the leader slot pack closed before
   (since boot for the first), as a slot's batches come before it
   opens.  Pack publishes one as it closes each leader slot; the yucacl
   tile sends it to the builder that owned the slot, with its own
   counts, as a ClientSlotReport (fd_yucacl_report.c).
   local_held is by the transaction's source (a FD_TXN_M_TPU_SOURCE_*,
   YucaclLocalHeld summed over when it came); the other arrays are in
   the order of pack's metrics enums: batch YucaclBatchStage, wait_ns
   YucaclBatchWait, head_conflict YucaclHeadConflict.
   sig_sampled counts the local transactions held whose first
   signature's first byte is below FD_YUCACL_SIG_SAMPLE_BELOW (1 in
   64, the same ones at every validator), sig the first
   FD_YUCACL_SLOT_SIG_MAX of them.  held_outside_sampled and
   held_outside_sig are the same sample of the Block Engine packets
   held outside the leader window with the forward window closed
   (pack_tile_yucacl_local_phase's after) since the last owned slot
   pack closed: the next owned slot carries them, normally the first
   of the next leader window, and a slot not owned none.  If the tile
   reports no ClientSlotReport for that slot, they are not sent. */

#define FD_YUCACL_SIG_SAMPLE_BELOW (4)
#define FD_YUCACL_SLOT_SIG_MAX     (32UL)

struct fd_yucacl_slot {
  ulong slot;
  ulong local_held   [ 6 ];
  ulong batch        [ 6 ];
  ulong wait_ns      [ 6 ];
  ulong head_conflict[ 3 ];
  long  first_schedule_delay_ns; /* pack opening the slot to its first batch scheduled, 0 if it scheduled none */
  ulong sig_sampled;
  uchar owned;                   /* pack packed the slot in client mode */
  uchar sig[ FD_YUCACL_SLOT_SIG_MAX ][ 64 ];
  ulong held_outside_sampled;
  uchar held_outside_sig[ FD_YUCACL_SLOT_SIG_MAX ][ 64 ];
};

typedef struct fd_yucacl_slot fd_yucacl_slot_t;

#define FD_YUCACL_SLOT_DEPTH (128UL)

#define FD_YUCACL_RESULT_SIG( gen, ord, committed ) \
  (FD_YUCACL_PACK_SIG_RESULT|((ulong)!!(committed)<<1)|((ulong)(gen)<<16)|((ulong)(ord)<<32))
#define FD_YUCACL_SIG_IS_RESULT( sig )     (!!((sig)&FD_YUCACL_PACK_SIG_RESULT))
#define FD_YUCACL_RESULT_SIG_COMMITTED( sig ) (!!((sig)&2UL))
#define FD_YUCACL_RESULT_SIG_GEN( sig )    ((ushort)((sig)>>16))
#define FD_YUCACL_RESULT_SIG_ORD( sig )    ((uint)((sig)>>32))

#endif /* HEADER_fd_src_disco_yucacl_fd_yucacl_h */
