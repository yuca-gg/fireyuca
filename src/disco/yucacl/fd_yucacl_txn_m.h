#ifndef HEADER_fd_src_disco_yucacl_fd_yucacl_txn_m_h
#define HEADER_fd_src_disco_yucacl_fd_yucacl_txn_m_h

/* Helpers on fd_txn_m_t for the Yuca batches, whose metadata
   overlays the Block Engine fields.  Included at the end of fd_txn_m.h. */

#include "../fd_txn_m.h"
#include <stddef.h> /* offsetof */

FD_STATIC_ASSERT( sizeof(fd_txn_m_t)==88UL, fd_txn_m_layout );

/* The yucacl tile writes bundle_id and bundle_txn_cnt through the
   yucacl member and every later tile reads them through block_engine:
   they must stay a common initial sequence. */
#define FD_YUCACL_TXN_M_OVERLAY( f ) \
  ( offsetof(fd_txn_m_t, yucacl.f)==offsetof(fd_txn_m_t, block_engine.f) && \
    sizeof(((fd_txn_m_t *)NULL)->yucacl.f)==sizeof(((fd_txn_m_t *)NULL)->block_engine.f) )
FD_STATIC_ASSERT( FD_YUCACL_TXN_M_OVERLAY( bundle_id      ), yucacl_txn_m_bundle_id_overlay      );
FD_STATIC_ASSERT( FD_YUCACL_TXN_M_OVERLAY( bundle_txn_cnt ), yucacl_txn_m_bundle_txn_cnt_overlay );
FD_STATIC_ASSERT( sizeof(((fd_txn_m_t *)NULL)->yucacl)<=sizeof(((fd_txn_m_t *)NULL)->block_engine), yucacl_txn_m_fits );
#undef FD_YUCACL_TXN_M_OVERLAY

/* fd_txn_m_failure_group_id returns the id verify, dedup and resolv
   track peer failures by: once a member fails, the rest of its group is
   dropped.  A Block Engine bundle is grouped by its bundle_id, an
   atomic Yuca batch (the only kind with more than one transaction)
   by its seq_id, in a namespace disjoint from bundle ids, even alone:
   pack then answers the batch from its first failed member.  0 is no
   group. */

static inline ulong
fd_txn_m_failure_group_id( fd_txn_m_t const * txnm ) {
  if( FD_UNLIKELY( txnm->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA && txnm->block_engine.bundle_id ) ) {
    return (1UL<<63) | ((ulong)txnm->yucacl.seq_id+1UL);
  }
  return txnm->block_engine.bundle_id;
}

#endif /* HEADER_fd_src_disco_yucacl_fd_yucacl_txn_m_h */
