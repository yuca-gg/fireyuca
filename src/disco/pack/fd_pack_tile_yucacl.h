#ifndef HEADER_fd_src_disco_pack_fd_pack_tile_yucacl_h
#define HEADER_fd_src_disco_pack_fd_pack_tile_yucacl_h

/* The yucacl part of the pack tile: its types and fd_pack_ctx_t fields
   (PACK_TILE_YUCACL_CTX).  Included once by fd_pack_tile.c; the
   functions are in fd_pack_tile_yucacl.c, which fd_pack_tile.c includes
   after update_metric_state. */

#include "../yucacl/fd_yucacl.h"
#include "../yucacl/fd_yucacl_result.h"
#include "../metrics/generated/fd_metrics_pack.h"
#include "../../flamenco/leaders/fd_leaders.h" /* FD_EPOCH_SLOTS_PER_ROTATION */

/* While a slot does not change, pack publishes its leader state at most
   this often, and only when it changed. */

#define PACK_YUCACL_LEADER_STATE_INTERVAL_NS ((long)5e6)

/* With CU rebates, a Yuca batch at the head that does not fit the block
   waits this long once every execle is idle before it is answered: an
   execle publishes its rebates in batches, up to 128 of its loops after
   its last microblock (REBATE_BATCH_IDLE_LOOPS, fd_execle_tile.c), and
   a rebate it does not see in time costs the batch its place in the
   block. */

#define PACK_YUCACL_REBATE_GRACE_NS ((long)1e6)

/* A leader slot the builder owns, with no batch for it come by this
   long after it opened, is taken back with the rest of its leader
   window (pack_tile_yucacl_after_credit_begin).  Twice
   the longest first batch delay measured (about 20 ms).  A test sets
   it past its own clock. */

#ifndef PACK_YUCACL_RECLAIM_NS
#define PACK_YUCACL_RECLAIM_NS ((long)40e6)
#endif

/* PACK_YUCACL_SEEN_CNT: the slots the latest batches came for, by slot
   modulo it, cover those a batch waits in pack for
   (FD_YUCACL_HOLD_SLOTS_AHEAD past the slot under way) */

#define PACK_YUCACL_SEEN_CNT (8UL)
FD_STATIC_ASSERT( PACK_YUCACL_SEEN_CNT>FD_YUCACL_HOLD_SLOTS_AHEAD, yucacl_seen );

/* The slot pack_tile_yucacl_local_lead counts the lead of a local
   transaction in: Alpenglow's 200 ms.  Fixed: on a cluster with longer
   slots the lead reads short. */

#define PACK_YUCACL_LEAD_SLOT_NS ((long)200e6)

/* pack_yucacl is unreliable: pack keeps its own credit on it for the
   results, from the yucacl tile's fseq of it, short of this many frags
   for the leader states, which take no credit. */

#define PACK_YUCACL_RESULT_CREDIT_RESERVE (64UL)

/* pack_yucacl_work_t is a Yuca batch pack holds, pending (in pack)
   or scheduled (to an execle tile, until motor reports every member).  It
   stays at its pool index from append to removal, so its members' sig
   map elements never move: it is in the pending dlist (arrival order)
   or the scheduled one, and the free pool otherwise (next is the pool's
   while free, the dlist's while tracked). */

struct pack_yucacl_work {
  ulong            max_schedule_slot; /* once scheduled, the slot it was scheduled in */
  long             rx_ns;             /* its message's arrival at the yucacl tile */
  long             insert_ns;         /* pack took it whole */
  uint             seq_id;
  uint             prev;
  uint             next;
  ushort           scheduler_gen;
  uchar            txn_cnt;
  uchar            saw_unlanded;      /* a member executed and failed */
  uchar            indexed_mask;      /* bit j set while sig[j] has an entry in the sig map */
  uchar            scheduled;
  fd_ed25519_sig_t sig[ FD_PACK_MAX_TXN_PER_BUNDLE ];
};

typedef struct pack_yucacl_work pack_yucacl_work_t;

#define POOL_NAME  pack_yucacl_work_pool
#define POOL_T     pack_yucacl_work_t
#define POOL_IDX_T uint
#include "../../util/tmpl/fd_pool.c"

#define DLIST_NAME  pack_yucacl_work_dlist
#define DLIST_ELE_T pack_yucacl_work_t
#define DLIST_IDX_T uint
#include "../../util/tmpl/fd_dlist.c"

/* PACK_YUCACL_WORK_MAX caps the batches pack tracks, pending and
   scheduled.  One more is answered CONTAINER_FULL. */

#define PACK_YUCACL_WORK_MAX (8192UL)

/* The members' signatures, by their first 8 bytes (all 64 compared on a
   lookup).  Member j of yucacl_work[i] is element
   i*FD_PACK_MAX_TXN_PER_BUNDLE+j of the pool. */

struct pack_yucacl_sig_ele {
  ulong key;
  uint  next;
  uint  prev;
  uint  work_idx;
  uchar txn_idx;
};

typedef struct pack_yucacl_sig_ele pack_yucacl_sig_ele_t;

#define MAP_NAME                           pack_yucacl_sig_map
#define MAP_ELE_T                          pack_yucacl_sig_ele_t
#define MAP_KEY                            key
#define MAP_IDX_T                          uint
#define MAP_NEXT                           next
#define MAP_PREV                           prev
#define MAP_MULTI                          1
#define MAP_OPTIMIZE_RANDOM_ACCESS_REMOVAL 1
#include "../../util/tmpl/fd_map_chain.c"

/* is_bundle: whether the resolv frag is a bundle member, and of which kind */

#define PACK_TILE_BUNDLE_KIND_NONE         (0)
#define PACK_TILE_BUNDLE_KIND_BLOCK_ENGINE (1)
#define PACK_TILE_BUNDLE_KIND_YUCACL       (2)

#define PACK_TILE_YUCACL_CTX                                                                       \
  /* pack_yucacl: leader states and results for the yucacl tile (out_idx ULONG_MAX without it,  \
     and then none of the rest is used) */                                                     \
  fd_pack_out_ctx_t        yucacl_out;                                                             \
  fd_yucacl_leader_state_t yucacl_last_leader_state; /* last published, slot ULONG_MAX if none */  \
  long                     yucacl_leader_state_next_ticks;                                         \
                                                                                                   \
  /* The yucacl_slot link: each leader slot's counts for the yucacl tile (fd_yucacl_slot_t), mem   \
     NULL without it.  yucacl_slot is the one being built (the sampled signatures since the slot   \
     opened; the rest filled as the slot ends, then yucacl_slot_due until it is published),        \
     yucacl_slot_base the cumulative counts its own are taken from */                              \
  fd_pack_out_ctx_t        yucacl_slot_out;                                                        \
  fd_yucacl_slot_t         yucacl_slot[1];                                                         \
  fd_yucacl_slot_t         yucacl_slot_base[1];                                                    \
  int                      yucacl_slot_due;                                                        \
                                                                                                   \
  ulong *  yucacl_status;           /* the status word (fd_yucacl.h), NULL without the tile */     \
  ulong *  yucacl_gen;              /* the ownership generation (fd_yucacl.h) */                   \
  ushort   yucacl_ownership_gen;    /* the generation whose batches pack takes */                  \
  int      yucacl_override;         /* client mode: OVERRIDE_ACTIVE as after_credit took it */     \
  ulong    yucacl_deferred_slot;    /* the last slot a takeover waited for, ULONG_MAX if none */   \
  ulong    yucacl_takeover_deferred;                                                               \
  ulong    yucacl_min_slot;         /* batches for a slot before this are over */                  \
  ulong    yucacl_reclaim_until;    /* the last slot of the leader window pack took back, 0 if none \
                                       (one ends at a slot%4==3): its slots are packed stock */     \
  ulong    yucacl_batch_seen[ PACK_YUCACL_SEEN_CNT ]; /* by slot modulo, the slot the latest batch  \
                                       of this generation for one came for, 0 if none */            \
  ulong    yucacl_reclaim[ FD_METRICS_ENUM_YUCACL_RECLAIM_CNT ];                                    \
  int      yucacl_ib_associated;    /* crank->last_sig is the Yuca initializer of ... */           \
  ulong    yucacl_ib_slot;          /* ... this slot ... */                                        \
  ushort   yucacl_ib_ownership_gen; /* ... and this generation */                                  \
  ulong    yucacl_identity_mismatch_cnt;                                                           \
  long     yucacl_dnf_idle_ns;      /* the head first did not fit with every execle idle, 0 if not  \
                                       so since the last microblock */                             \
  ulong    yucacl_dnf_held;         /* scheduler_gen<<32|seq_id of the head that waits for the      \
                                       rebate grace, ULONG_MAX if none */                          \
  fd_bundle_crank_tip_payment_config_t yucacl_prev_config_before_ib[1]; /* restored if an          \
                                       unscheduled initializer is deleted */                       \
                                                                                                   \
  /* The block engine's builder report (NULL without the bundle tile), and the last                \
     consistent copy the crank names for the batches */                                            \
  fd_yucacl_fee_t const * yucacl_fee;                                                              \
  block_builder_info_t    yucacl_fee_meta[1];                                                      \
  long                    yucacl_fee_valid_until;                                                  \
  /* The report's seq at the last client mode crank check, and at the last one that found the     \
     crank up to date in the leader slot (ULONG_MAX if none since it opened): until the seq moves \
     on, the crank stays up to date and is not checked again */                                    \
  ulong                   yucacl_crank_seq;                                                        \
  ulong                   yucacl_crank_ok_seq;                                                     \
                                                                                                   \
  /* The batch being assembled, while is_yucacl, as current_bundle a Block Engine bundle: the      \
     two arrive interleaved (through verify:0), so each has its own storage */                     \
  struct {                                                                                         \
    ulong  id;                   /* seq_id+1 */                                                    \
    ulong  txn_cnt;                                                                                \
    ulong  txn_received;                                                                           \
    ulong  min_blockhash_height;                                                                   \
    fd_txn_e_t *         _txn[ FD_PACK_MAX_TXN_PER_BUNDLE ];                                       \
    fd_txn_e_t * const * bundle; /* points to _txn when non-NULL */                                \
    ulong  max_schedule_slot;                                                                      \
    long   rx_ns;                                                                                  \
    ushort scheduler_gen;                                                                          \
    ushort ownership_gen;                                                                          \
    int    is_yucacl;                                                                              \
  } yucacl_cur[1];                                                                                 \
                                                                                                   \
  /* The batches pack tracks, yucacl_work_cnt in the pool, yucacl_scheduled_cnt of them           \
     scheduled */                                                                                  \
  pack_yucacl_work_t *           yucacl_work;                                                      \
  pack_yucacl_work_dlist_t *     yucacl_pending;                                                   \
  pack_yucacl_work_dlist_t *     yucacl_scheduled;                                                 \
  ulong                   yucacl_work_max;                                                         \
  ulong                   yucacl_work_cnt;                                                         \
  ulong                   yucacl_scheduled_cnt;                                                    \
  pack_yucacl_sig_ele_t * yucacl_sig_pool;                                                         \
  pack_yucacl_sig_map_t * yucacl_sig_map;                                                          \
  ulong                   yucacl_evicted_cnt; /* fd_pack_bundle_evicted_cnt last seen */           \
                                                                                                   \
  /* Results waiting for pack_yucacl, a ring of 2*yucacl_work_max */                               \
  fd_yucacl_result_t *    yucacl_result;                                                           \
  ulong const *           yucacl_out_cons; /* the yucacl tile's fseq of pack_yucacl */             \
  uint                    yucacl_ord;      /* the next answer number (fd_yucacl.h) */                \
  ulong                   yucacl_result_head;                                                      \
  ulong                   yucacl_result_cnt;                                                       \
                                                                                                   \
  ulong yucacl_batch        [ FD_METRICS_ENUM_YUCACL_BATCH_STAGE_CNT    ];                         \
  ulong yucacl_dropped      [ FD_METRICS_ENUM_YUCACL_PACK_DROP_CNT      ];                         \
  ulong yucacl_local_held   [ FD_METRICS_ENUM_YUCACL_LOCAL_HELD_CNT     ];                         \
  fd_histf_t yucacl_local_lead[1];                                                                 \
  /* replay's last next leader message (pack_tile_yucacl_local_phase): the slot replay reset to,  \
     the next leader slot it named (ULONG_MAX if none) and when it came */                         \
  ulong yucacl_next_leader_reset_slot;                                                             \
  ulong yucacl_next_leader_slot;                                                                   \
  long  yucacl_next_leader_ns;                                                                     \
  /* The sample of the Block Engine packets held after the window (fd_yucacl_slot_t's              \
     held_outside), for the next owned slot */                                                     \
  ulong yucacl_held_outside_sampled;                                                               \
  uchar yucacl_held_outside_sig[ FD_YUCACL_SLOT_SIG_MAX ][ 64 ];                                   \
  ulong yucacl_crank_builder[ FD_METRICS_ENUM_YUCACL_CRANK_BUILDER_CNT  ];                         \
  ulong yucacl_result_dropped;                                                                     \
  ulong yucacl_abandoned    [ FD_METRICS_ENUM_YUCACL_ABANDON_CNT        ];                         \
  ulong yucacl_head_blocked    [ FD_METRICS_ENUM_YUCACL_HEAD_BLOCKED_CNT      ];                         \
  fd_histf_t yucacl_rx_to_first_outcome[1];                                                        \
                                                                                                   \
  /* Where that time went (pack_tile_yucacl_first_outcome): the batch at the head of the pending  \
     ones is timed by what it waits on, pack_tile_yucacl_head_wait */                               \
  ulong yucacl_wait_ns     [ FD_METRICS_ENUM_YUCACL_BATCH_WAIT_CNT    ];                            \
  ulong yucacl_head_conflict[ FD_METRICS_ENUM_YUCACL_HEAD_CONFLICT_CNT ];                           \
  ulong yucacl_overtake    [ FD_METRICS_ENUM_YUCACL_OVERTAKE_CNT      ];                            \
  int   yucacl_overtake_due;        /* pack changed since the last search for a batch to run ahead of the head (pack_tile_yucacl_overtake) */ \
  ulong yucacl_overtake_idle;       /* execle_idle_bitset at that search */                         \
  int   yucacl_overtake_tried;      /* this credit's last schedule was of such a batch, not of the head */ \
  ulong yucacl_head_idx;            /* the pending head timed, ULONG_MAX if none */                 \
  long  yucacl_head_ns;             /* when it was first seen at the head */                       \
  int   yucacl_head_state;          /* what it waits on, a FD_METRICS_ENUM_YUCACL_BATCH_WAIT_V_*_IDX */ \
  long  yucacl_head_state_ns;       /* since when */                                               \
  ulong yucacl_head_acc[ FD_METRICS_ENUM_YUCACL_BATCH_WAIT_CNT ]; /* its time in the states before */ \
                                                                                                   \
  /* The leader slot's first Yuca batch taken whole and scheduled, 0 if none yet */                \
  long       yucacl_first_insert_ns;                                                               \
  long       yucacl_first_schedule_ns;                                                             \
  ulong      yucacl_first_insert  [ FD_METRICS_ENUM_YUCACL_FIRST_EVENT_CNT ];                      \
  ulong      yucacl_first_schedule[ FD_METRICS_ENUM_YUCACL_FIRST_EVENT_CNT ];                      \
  fd_histf_t yucacl_first_schedule_delay[1];                                                       \
  int        yucacl_in_window;          /* the leader slot is a window's 2nd to 4th */             \
  fd_histf_t yucacl_window_first_schedule_delay[1];                                                \
  ulong      yucacl_last_finished_slot; /* the last leader slot pack closed, ULONG_MAX if none */  \
  long       yucacl_became_leader_ns;   /* pack opened leader_slot */

#endif /* HEADER_fd_src_disco_pack_fd_pack_tile_yucacl_h */
