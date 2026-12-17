#ifndef HEADER_fd_src_disco_fd_txn_yucacl_h
#define HEADER_fd_src_disco_fd_txn_yucacl_h

/* The Yuca batch metadata a transaction carries from the yucacl tile
   to execution: fd_txn_m_yucacl_t is the yucacl member of fd_txn_m_t
   (verify, dedup, resolv, pack) and fd_txn_yucacl_t that of fd_txn_e_t
   (pack, execle).  Valid only when source_tpu is
   FD_TXN_M_TPU_SOURCE_YUCA. */

#include "../util/fd_util_base.h"

/* A builder's batch never carries a commission, so its metadata
   overlays fd_txn_m_t's block_engine fields.  bundle_id and
   bundle_txn_cnt are a common initial sequence with block_engine,
   which stays the spelling for reading them (fd_yucacl_txn_m.h). */

struct fd_txn_m_yucacl {
  ulong  bundle_id;         /* seq_id+1 for a revert_on_error batch, else 0 */
  ulong  bundle_txn_cnt;    /* txn_cnt on a revert_on_error batch's first member, else 0 */
  ulong  max_schedule_slot; /* the slot the batch is for (inclusive) */
  uint   seq_id;            /* the builder's id of the batch, which its result answers */
  ushort scheduler_gen;     /* the session the batch came from (results go back to it) */
  ushort ownership_gen;     /* the ownership generation it was handed to pack in (pack drops a retired one's) */
  uchar  txn_cnt;           /* transactions in the batch */
  uchar  batch_idx;         /* this transaction's index in it */
  uchar  revert_on_error   : 1; /* atomic: the batch commits whole or not at all */
  uchar  preprocess_failed : 1; /* verify, dedup or resolv failed it: pack answers the batch */
};

typedef struct fd_txn_m_yucacl fd_txn_m_yucacl_t;

/* What pack hands execle with each Yuca transaction */

struct fd_txn_yucacl {
  uint   seq_id;
  ushort scheduler_gen;
  uchar  batch_idx;
  uchar  revert_on_error;
  uint   ord;             /* the number pack gave the batch when it scheduled it (fd_yucacl.h), on its first member */
  ushort queue_us;        /* its arrival to that scheduling (fd_yucacl_result_t's queue_us), on its first member */
  ushort not_ready_us;    /* fd_yucacl_result_t's not_ready_us, on its first member */
  ushort head_us;         /* fd_yucacl_result_t's head_us, on its first member */
};

typedef struct fd_txn_yucacl fd_txn_yucacl_t;

FD_STATIC_ASSERT( sizeof(fd_txn_yucacl_t)<=64UL, txn_yucacl_fits_its_pad ); /* fd_txn_e_t keeps its size */

#endif /* HEADER_fd_src_disco_fd_txn_yucacl_h */
