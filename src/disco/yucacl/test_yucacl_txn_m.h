#ifndef HEADER_fd_src_disco_yucacl_test_yucacl_txn_m_h
#define HEADER_fd_src_disco_yucacl_test_yucacl_txn_m_h

/* Test helpers for the verify, dedup and resolv hooks: a transaction of
   the Yuca builder as the yucacl tile hands it to verify (parsed,
   source_tpu YUCA, its batch in the yucacl member), and a Block
   Engine bundle member as the bundle tile does. */

#include "../fd_txn_m.h"
#include "../../ballet/ed25519/fd_ed25519.h"

static uchar test_yucacl_priv[ 32 ] = { 7 };

/* test_yucacl_txn writes a transaction signed by test_yucacl_priv:
   legacy, or v0 with one address lookup table if alt; tag makes it
   unique (its blockhash byte and instruction data). */

FD_FN_UNUSED static void
test_yucacl_txn( fd_txn_m_t * txnm,
                 uchar        tag,
                 int          alt ) {
  fd_sha512_t sha[1];
  FD_TEST( fd_sha512_join( fd_sha512_new( sha ) ) );
  uchar pub[ 32 ];
  FD_TEST( fd_ed25519_public_from_private( pub, test_yucacl_priv, sha ) );

  uchar * p   = fd_txn_m_payload( txnm );
  ulong   off = 0UL;
  p[ off++ ] = 1;                                     /* one signature */
  off += 64UL;
  ulong msg_off = off;
  if( alt ) p[ off++ ] = 0x80;                        /* v0 */
  p[ off++ ] = 1; p[ off++ ] = 0; p[ off++ ] = 1;     /* 1 signer, 1 readonly unsigned */
  p[ off++ ] = 2;                                     /* the payer, the system program */
  fd_memcpy( p+off, pub, 32UL ); off += 32UL;
  memset( p+off, 0,   32UL );    off += 32UL;
  memset( p+off, tag, 32UL );    off += 32UL;         /* recent blockhash */
  p[ off++ ] = 1;                                     /* one instruction */
  p[ off++ ] = 1; p[ off++ ] = 0; p[ off++ ] = 1; p[ off++ ] = tag;
  if( alt ) {
    p[ off++ ] = 1;                                   /* one table */
    memset( p+off, 0x77, 32UL ); off += 32UL;
    p[ off++ ] = 1; p[ off++ ] = 0;                   /* one writable index */
    p[ off++ ] = 0;
  }
  fd_ed25519_sign( p+1, p+msg_off, off-msg_off, pub, test_yucacl_priv, sha );

  txnm->payload_sz = (ushort)off;
  txnm->txn_t_sz   = (ushort)fd_txn_parse( p, off, fd_txn_m_txn_t( txnm ), NULL );
  FD_TEST( txnm->txn_t_sz );
}

/* test_yucacl_txn_m fills txnm with a builder transaction: member
   batch_idx of batch seq_id (txn_cnt members, atomic or a single). */

FD_FN_UNUSED static void
test_yucacl_txn_m( fd_txn_m_t * txnm,
                   uchar        tag,
                   int          alt,
                   uint         seq_id,
                   uchar        txn_cnt,
                   uchar        batch_idx,
                   int          atomic ) {
  *txnm = (fd_txn_m_t){
    .source_tpu = FD_TXN_M_TPU_SOURCE_YUCA,
    .yucacl = {
      .bundle_id         = atomic ? (ulong)seq_id+1UL : 0UL,
      .bundle_txn_cnt    = atomic && !batch_idx ? (ulong)txn_cnt : 0UL,
      .max_schedule_slot = 100UL,
      .seq_id            = seq_id,
      .txn_cnt           = txn_cnt,
      .batch_idx         = batch_idx,
      .revert_on_error   = !!atomic
    }
  };
  test_yucacl_txn( txnm, tag, alt );
}

/* test_be_txn_m fills txnm with a member of Block Engine bundle
   bundle_id (txn_cnt members), parsed. */

FD_FN_UNUSED static void
test_be_txn_m( fd_txn_m_t * txnm,
               uchar        tag,
               ulong        bundle_id,
               ulong        txn_cnt ) {
  *txnm = (fd_txn_m_t){
    .source_tpu   = FD_TXN_M_TPU_SOURCE_BUNDLE,
    .block_engine = { .bundle_id = bundle_id, .bundle_txn_cnt = txn_cnt }
  };
  test_yucacl_txn( txnm, tag, 0 );
}

#endif /* HEADER_fd_src_disco_yucacl_test_yucacl_txn_m_h */
