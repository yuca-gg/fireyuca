/* test_yucacl_proto: the client's codec of the YucaApi protocol
   speaks the builder's bytes.  Every vector below is protoc 36.1
   --encode of the values shown, and the bytes the builder writes for
   them.
   A message the client sends must encode to its vector byte for byte;
   every vector must decode, and what it decodes to must encode back
   to it. */

#include "yuca_api.pb.h"
#include "../../../third_party/nanopb/pb_encode.h"
#include "../../../third_party/nanopb/pb_decode.h"

/* Sent by the client */

/* SchedulerMessage { v0 { auth_proof { challenge_to_sign "challenge-1",
   validator_pubkey "pubkey", signature "signature" } } } */
static uchar const auth_proof_bytes[ 36 ] = {
  0x0a, 0x22, 0x22, 0x20, 0x0a, 0x0b, 0x63, 0x68, 0x61, 0x6c, 0x6c, 0x65, 0x6e, 0x67, 0x65, 0x2d,
  0x31, 0x12, 0x06, 0x70, 0x75, 0x62, 0x6b, 0x65, 0x79, 0x1a, 0x09, 0x73, 0x69, 0x67, 0x6e, 0x61,
  0x74, 0x75, 0x72, 0x65
};

/* The same with holds_later_slot_batches true (field 4), as the client
   sends it; the one above is a client that does not announce it */
static uchar const auth_proof_holds_bytes[ 38 ] = {
  0x0a, 0x24, 0x22, 0x22, 0x0a, 0x0b, 0x63, 0x68, 0x61, 0x6c, 0x6c, 0x65, 0x6e, 0x67, 0x65, 0x2d,
  0x31, 0x12, 0x06, 0x70, 0x75, 0x62, 0x6b, 0x65, 0x79, 0x1a, 0x09, 0x73, 0x69, 0x67, 0x6e, 0x61,
  0x74, 0x75, 0x72, 0x65, 0x20, 0x01
};

/* SchedulerMessage { v0 { heart_beat { time_sent_microseconds 1760000000123456 } } } */
static uchar const heart_beat_bytes[ 13 ] = {
  0x0a, 0x0b, 0x0a, 0x09, 0x08, 0xc0, 0xc4, 0xbf, 0xf6, 0xde, 0x96, 0x90, 0x03
};

/* SchedulerMessage { v0 { pong { id 3735928559 } } } */
static uchar const pong_bytes[ 10 ] = {
  0x0a, 0x08, 0x2a, 0x06, 0x08, 0xef, 0xfd, 0xb6, 0xf5, 0x0d
};

/* SchedulerMessage { v0 { leader_state { slot 312000123, tick 17,
   slot_cu_budget_remaining 47000000, parent_slot 312000121,
   parent_block_id 01..20, atomic_batches_enabled false,
   slot_remaining_ns 199900000 } } } */
static uchar const leader_state_bytes[ 64 ] = {
  0x0a, 0x3e, 0x12, 0x3c, 0x08, 0xfb, 0xfc, 0xe2, 0x94, 0x01, 0x10, 0x11, 0x18, 0xc0, 0xd3, 0xb4,
  0x16, 0x20, 0xf9, 0xfc, 0xe2, 0x94, 0x01, 0x2a, 0x20, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
  0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
  0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0x30, 0x00, 0x40, 0xe0, 0xf6, 0xa8, 0x5f
};

/* SchedulerMessage { v0 { multiple_atomic_txn_batch_result {
     results { seq_id 7, committed {
                 transaction_results { cus_consumed 1500, feepayer_balance_lamports 1000000000,
                                       loaded_accounts_data_size 4096, execution_success true }
                 transaction_results { cus_consumed 300 } },
               leader_residence_us 85 }
     results { seq_id 8, not_committed { transaction_error { index 1, reason INSUFFICIENT_FUNDS_FOR_FEE } },
               leader_residence_us 12 }
     results { seq_id 9, not_committed { scheduling_error POH_TIMEOUT } } } } }
   POH_TIMEOUT is 0, on the wire all the same: a set oneof member
   always is. */
static uchar const results_bytes[ 55 ] = {
  0x0a, 0x35, 0x1a, 0x33, 0x0a, 0x1b, 0x08, 0x07, 0x12, 0x15, 0x0a, 0x0e, 0x08, 0xdc, 0x0b, 0x10,
  0x80, 0x94, 0xeb, 0xdc, 0x03, 0x18, 0x80, 0x20, 0x20, 0x01, 0x0a, 0x03, 0x08, 0xac, 0x02, 0x20,
  0x55, 0x0a, 0x0c, 0x08, 0x08, 0x1a, 0x06, 0x0a, 0x04, 0x08, 0x01, 0x10, 0x04, 0x20, 0x0c, 0x0a,
  0x06, 0x08, 0x09, 0x1a, 0x02, 0x10, 0x00
};

/* ForwardBundlesMessage { auth_proof { challenge_to_sign "chal",
   validator_pubkey "pub", signature "sig" } } */
static uchar const fwd_proof_bytes[ 18 ] = {
  0x0a, 0x10, 0x0a, 0x04, 0x63, 0x68, 0x61, 0x6c, 0x12, 0x03, 0x70, 0x75, 0x62, 0x1a, 0x03, 0x73,
  0x69, 0x67
};

/* ForwardBundlesMessage { forwarded_bundle {
     packets { data 01 02 03, meta { size 3 } }
     packets { data 04 05,    meta { size 2, flags { revert_on_error } } }
     bundle_id 4242, commission 5, commission_pubkey "key" } } */
static uchar const fwd_bundle_bytes[ 37 ] = {
  0x12, 0x23, 0x0a, 0x09, 0x0a, 0x03, 0x01, 0x02, 0x03, 0x12, 0x02, 0x08, 0x03, 0x0a, 0x0c, 0x0a,
  0x02, 0x04, 0x05, 0x12, 0x06, 0x08, 0x02, 0x12, 0x02, 0x10, 0x01, 0x10, 0x92, 0x21, 0x18, 0x05,
  0x22, 0x03, 0x6b, 0x65, 0x79
};

/* Received by the client */

/* AuthChallengeResponse { challenge_to_sign "challenge-1" } */
static uchar const challenge_bytes[ 13 ] = {
  0x0a, 0x0b, 0x63, 0x68, 0x61, 0x6c, 0x6c, 0x65, 0x6e, 0x67, 0x65, 0x2d, 0x31
};

/* ConfigResponse { yuca_config { tpu_sock { ip "10.0.0.1", port 8003 },
   tpu_fwd_sock { ip "10.0.0.1", port 8004 }, shred_socks { ip "10.0.0.2",
   port 8001 }, shred_socks { ip "2001:db8::1", port 8002 } } } */
static uchar const config_bytes[ 65 ] = {
  0x12, 0x3f, 0x1a, 0x0d, 0x0a, 0x08, 0x31, 0x30, 0x2e, 0x30, 0x2e, 0x30, 0x2e, 0x31, 0x10, 0xc3,
  0x3e, 0x22, 0x0d, 0x0a, 0x08, 0x31, 0x30, 0x2e, 0x30, 0x2e, 0x30, 0x2e, 0x31, 0x10, 0xc4, 0x3e,
  0x2a, 0x0d, 0x0a, 0x08, 0x31, 0x30, 0x2e, 0x30, 0x2e, 0x30, 0x2e, 0x32, 0x10, 0xc1, 0x3e, 0x2a,
  0x10, 0x0a, 0x0b, 0x32, 0x30, 0x30, 0x31, 0x3a, 0x64, 0x62, 0x38, 0x3a, 0x3a, 0x31, 0x10, 0xc2,
  0x3e
};

/* SchedulerResponse { v0 { ping { id 3735928559 } } } */
static uchar const ping_bytes[ 10 ] = {
  0x0a, 0x08, 0x1a, 0x06, 0x08, 0xef, 0xfd, 0xb6, 0xf5, 0x0d
};

/* SchedulerResponse { v0 { heart_beat { time_sent_microseconds
   1760000000123456, standby true } } } */
static uchar const builder_hb_bytes[ 15 ] = {
  0x0a, 0x0d, 0x0a, 0x0b, 0x08, 0xc0, 0xc4, 0xbf, 0xf6, 0xde, 0x96, 0x90, 0x03, 0x10, 0x01
};

/* SchedulerResponse { v0 { multiple_atomic_txn_batch {
     batches { seq_id 7, max_schedule_slot 312000124,
               packets { data pkt_data(1,3),   meta { size 3,   flags {} } }
               packets { data pkt_data(2,150), meta { size 150, flags { revert_on_error } } } }
     batches { seq_id 8, max_schedule_slot 312000125,
               packets { data pkt_data(3,5),   meta { size 5,   flags { simple_vote_tx } } } } } } } */
static uchar const batches_bytes[ 222 ] = {
  0x0a, 0xdb, 0x01, 0x12, 0xd8, 0x01, 0x1a, 0xba, 0x01, 0x08, 0x07, 0x10, 0xfc, 0xfc, 0xe2, 0x94,
  0x01, 0x1a, 0x0b, 0x0a, 0x03, 0x1f, 0x26, 0x2d, 0x12, 0x04, 0x08, 0x03, 0x12, 0x00, 0x1a, 0xa2,
  0x01, 0x0a, 0x96, 0x01, 0x3e, 0x45, 0x4c, 0x53, 0x5a, 0x61, 0x68, 0x6f, 0x76, 0x7d, 0x84, 0x8b,
  0x92, 0x99, 0xa0, 0xa7, 0xae, 0xb5, 0xbc, 0xc3, 0xca, 0xd1, 0xd8, 0xdf, 0xe6, 0xed, 0xf4, 0xfb,
  0x02, 0x09, 0x10, 0x17, 0x1e, 0x25, 0x2c, 0x33, 0x3a, 0x41, 0x48, 0x4f, 0x56, 0x5d, 0x64, 0x6b,
  0x72, 0x79, 0x80, 0x87, 0x8e, 0x95, 0x9c, 0xa3, 0xaa, 0xb1, 0xb8, 0xbf, 0xc6, 0xcd, 0xd4, 0xdb,
  0xe2, 0xe9, 0xf0, 0xf7, 0xfe, 0x05, 0x0c, 0x13, 0x1a, 0x21, 0x28, 0x2f, 0x36, 0x3d, 0x44, 0x4b,
  0x52, 0x59, 0x60, 0x67, 0x6e, 0x75, 0x7c, 0x83, 0x8a, 0x91, 0x98, 0x9f, 0xa6, 0xad, 0xb4, 0xbb,
  0xc2, 0xc9, 0xd0, 0xd7, 0xde, 0xe5, 0xec, 0xf3, 0xfa, 0x01, 0x08, 0x0f, 0x16, 0x1d, 0x24, 0x2b,
  0x32, 0x39, 0x40, 0x47, 0x4e, 0x55, 0x5c, 0x63, 0x6a, 0x71, 0x78, 0x7f, 0x86, 0x8d, 0x94, 0x9b,
  0xa2, 0xa9, 0xb0, 0xb7, 0xbe, 0xc5, 0xcc, 0xd3, 0xda, 0xe1, 0xe8, 0xef, 0xf6, 0xfd, 0x04, 0x0b,
  0x12, 0x19, 0x20, 0x27, 0x2e, 0x35, 0x3c, 0x43, 0x4a, 0x51, 0x12, 0x07, 0x08, 0x96, 0x01, 0x12,
  0x02, 0x10, 0x01, 0x1a, 0x19, 0x08, 0x08, 0x10, 0xfd, 0xfc, 0xe2, 0x94, 0x01, 0x1a, 0x0f, 0x0a,
  0x05, 0x5d, 0x64, 0x6b, 0x72, 0x79, 0x12, 0x06, 0x08, 0x05, 0x12, 0x02, 0x08, 0x01
};

/* ForwardBundlesAck { bundles_received 300 } */
static uchar const ack_bytes[ 3 ] = {
  0x08, 0xac, 0x02
};

static uchar buf[ 1024 ];

/* encode_eq: msg encodes to exactly gold. */

static void
encode_eq( pb_msgdesc_t const * fields,
           void const *         msg,
           uchar const *        gold,
           ulong                gold_sz ) {
  pb_ostream_t os = pb_ostream_from_buffer( buf, sizeof(buf) );
  FD_TEST( pb_encode( &os, fields, msg ) );
  FD_TEST( os.bytes_written==gold_sz );
  FD_TEST( fd_memeq( buf, gold, gold_sz ) );
}

/* decode_rt: gold decodes into out (out_sz bytes, zeroed first, so no
   callback is set), and out encodes back to gold. */

static void
decode_rt( pb_msgdesc_t const * fields,
           void *               out,
           ulong                out_sz,
           uchar const *        gold,
           ulong                gold_sz ) {
  memset( out, 0, out_sz );
  pb_istream_t is = pb_istream_from_buffer( gold, gold_sz );
  FD_TEST( pb_decode( &is, fields, out ) );
  FD_TEST( !is.bytes_left );
  encode_eq( fields, out, gold, gold_sz );
}

/* enter positions sub on the length delimited field tag of stream, the
   only field the vectors carry at that level. */

static int
enter( pb_istream_t * stream,
       uint           tag,
       pb_istream_t * sub ) {
  pb_wire_type_t wire_type;
  uint32_t       got;
  bool           eof;
  if( !pb_decode_tag( stream, &wire_type, &got, &eof ) ) return 0;
  if( got!=tag || wire_type!=PB_WT_STRING ) return 0;
  return pb_make_string_substream( stream, sub );
}

static yuca_api_SchedulerMessage      msg;
static yuca_api_SchedulerMessage      msg_out;
static yuca_api_ForwardBundlesMessage fwd;
static yuca_api_ForwardBundlesMessage fwd_out;

static void
sched_msg_init( pb_size_t which_msg ) {
  msg = (yuca_api_SchedulerMessage)yuca_api_SchedulerMessage_init_zero;
  msg.which_versioned_msg        = yuca_api_SchedulerMessage_v0_tag;
  msg.versioned_msg.v0.which_msg = which_msg;
}

static void
test_sched_msg( void ) {
  sched_msg_init( yuca_api_SchedulerMessageV0_auth_proof_tag );
  yuca_types_AuthProof * proof = &msg.versioned_msg.v0.msg.auth_proof;
  fd_cstr_ncpy( proof->challenge_to_sign, "challenge-1", sizeof(proof->challenge_to_sign) );
  fd_cstr_ncpy( proof->validator_pubkey,  "pubkey",      sizeof(proof->validator_pubkey)  );
  fd_cstr_ncpy( proof->signature,         "signature",   sizeof(proof->signature)         );
  encode_eq( yuca_api_SchedulerMessage_fields, &msg, auth_proof_bytes, sizeof(auth_proof_bytes) );
  decode_rt( yuca_api_SchedulerMessage_fields, &msg_out, sizeof(msg_out), auth_proof_bytes, sizeof(auth_proof_bytes) );
  FD_TEST( msg_out.versioned_msg.v0.which_msg==yuca_api_SchedulerMessageV0_auth_proof_tag );
  FD_TEST( !strcmp( msg_out.versioned_msg.v0.msg.auth_proof.signature, "signature" ) );
  FD_TEST( !msg_out.versioned_msg.v0.msg.auth_proof.holds_later_slot_batches );
  proof->holds_later_slot_batches = 1;
  encode_eq( yuca_api_SchedulerMessage_fields, &msg, auth_proof_holds_bytes, sizeof(auth_proof_holds_bytes) );
  decode_rt( yuca_api_SchedulerMessage_fields, &msg_out, sizeof(msg_out), auth_proof_holds_bytes, sizeof(auth_proof_holds_bytes) );
  FD_TEST( !strcmp( msg_out.versioned_msg.v0.msg.auth_proof.signature, "signature" ) );
  FD_TEST( msg_out.versioned_msg.v0.msg.auth_proof.holds_later_slot_batches );

  sched_msg_init( yuca_api_SchedulerMessageV0_heart_beat_tag );
  msg.versioned_msg.v0.msg.heart_beat.time_sent_microseconds = 1760000000123456UL;
  encode_eq( yuca_api_SchedulerMessage_fields, &msg, heart_beat_bytes, sizeof(heart_beat_bytes) );
  decode_rt( yuca_api_SchedulerMessage_fields, &msg_out, sizeof(msg_out), heart_beat_bytes, sizeof(heart_beat_bytes) );
  FD_TEST( msg_out.versioned_msg.v0.msg.heart_beat.time_sent_microseconds==1760000000123456UL );

  sched_msg_init( yuca_api_SchedulerMessageV0_pong_tag );
  msg.versioned_msg.v0.msg.pong.id = 3735928559U;
  encode_eq( yuca_api_SchedulerMessage_fields, &msg, pong_bytes, sizeof(pong_bytes) );
  decode_rt( yuca_api_SchedulerMessage_fields, &msg_out, sizeof(msg_out), pong_bytes, sizeof(pong_bytes) );
  FD_TEST( msg_out.versioned_msg.v0.msg.pong.id==3735928559U );

  sched_msg_init( yuca_api_SchedulerMessageV0_leader_state_tag );
  yuca_types_LeaderState * ls = &msg.versioned_msg.v0.msg.leader_state;
  ls->slot                       = 312000123UL;
  ls->tick                       = 17U;
  ls->slot_cu_budget_remaining   = 47000000U;
  ls->has_parent_slot            = 1;
  ls->parent_slot                = 312000121UL;
  ls->has_parent_block_id        = 1;
  for( ulong i=0UL; i<32UL; i++ ) ls->parent_block_id[ i ] = (uchar)(i+1UL);
  ls->has_atomic_batches_enabled = 1;
  ls->atomic_batches_enabled     = 0;
  ls->has_slot_remaining_ns      = 1;
  ls->slot_remaining_ns          = 199900000UL;
  encode_eq( yuca_api_SchedulerMessage_fields, &msg, leader_state_bytes, sizeof(leader_state_bytes) );
  decode_rt( yuca_api_SchedulerMessage_fields, &msg_out, sizeof(msg_out), leader_state_bytes, sizeof(leader_state_bytes) );
  ls = &msg_out.versioned_msg.v0.msg.leader_state;
  FD_TEST( ls->slot==312000123UL && ls->has_parent_block_id && ls->parent_block_id[ 31 ]==0x20 );
  FD_TEST( ls->has_atomic_batches_enabled && !ls->atomic_batches_enabled ); /* present and false */
  FD_TEST( ls->has_slot_remaining_ns && ls->slot_remaining_ns==199900000UL );
}

/* The batch results the client reports.  Their repeated fields are
   callbacks; nanopb clears a oneof member before decoding it, callbacks
   included, so a reader walks to them by tag, as the builder does. */

static yuca_types_TransactionCommittedResult const txn_ref[ 2 ] = {
  { .cus_consumed = 1500U, .feepayer_balance_lamports = 1000000000UL, .loaded_accounts_data_size = 4096U, .execution_success = 1 },
  { .cus_consumed =  300U }
};

typedef struct {
  ulong                                 res_cnt;
  yuca_types_AtomicTxnBatchResult       res[ 4 ];
  ulong                                 txn_cnt;
  yuca_types_TransactionCommittedResult txn[ 4 ];
} results_t;

static bool
encode_txns( pb_ostream_t *     stream,
             pb_field_t const * field,
             void * const *     arg ) {
  (void)arg;
  for( ulong i=0UL; i<2UL; i++ ) {
    if( !pb_encode_tag_for_field( stream, field ) ) return 0;
    if( !pb_encode_submessage( stream, yuca_types_TransactionCommittedResult_fields, txn_ref+i ) ) return 0;
  }
  return 1;
}

static bool
encode_results( pb_ostream_t *     stream,
                pb_field_t const * field,
                void * const *     arg ) {
  results_t const * ref = *arg;
  for( ulong i=0UL; i<ref->res_cnt; i++ ) {
    if( !pb_encode_tag_for_field( stream, field ) ) return 0;
    if( !pb_encode_submessage( stream, yuca_types_AtomicTxnBatchResult_fields, ref->res+i ) ) return 0;
  }
  return 1;
}

static bool
decode_txn( pb_istream_t *     stream,
            pb_field_t const * field,
            void **            arg ) {
  (void)field;
  results_t * out = *arg;
  if( out->txn_cnt>=4UL ) return 0;
  return pb_decode( stream, yuca_types_TransactionCommittedResult_fields, out->txn + out->txn_cnt++ );
}

static bool
decode_result( pb_istream_t *     stream,
               pb_field_t const * field,
               void **            arg ) {
  (void)field;
  results_t * out = *arg;
  if( out->res_cnt>=4UL ) return 0;

  /* the scalars and not_committed from a copy of the stream, then the
     committed transactions by tag */
  pb_istream_t copy = *stream;
  if( !pb_decode( &copy, yuca_types_AtomicTxnBatchResult_fields, out->res + out->res_cnt++ ) ) return 0;
  while( stream->bytes_left ) {
    pb_wire_type_t wire_type;
    uint32_t       tag;
    bool           eof;
    if( !pb_decode_tag( stream, &wire_type, &tag, &eof ) ) return 0;
    if( tag!=yuca_types_AtomicTxnBatchResult_committed_tag ) {
      if( !pb_skip_field( stream, wire_type ) ) return 0;
      continue;
    }
    pb_istream_t sub;
    if( wire_type!=PB_WT_STRING || !pb_make_string_substream( stream, &sub ) ) return 0;
    yuca_types_Committed committed = yuca_types_Committed_init_zero;
    committed.transaction_results.funcs.decode = decode_txn;
    committed.transaction_results.arg          = out;
    if( !pb_decode( &sub, yuca_types_Committed_fields, &committed ) ) return 0;
    if( !pb_close_string_substream( stream, &sub ) ) return 0;
  }
  return 1;
}

static void
test_results( void ) {
  static results_t ref;
  ref = (results_t){ .res_cnt = 3UL };
  yuca_types_AtomicTxnBatchResult * r = ref.res;
  r[ 0 ].seq_id              = 7U;
  r[ 0 ].which_result        = yuca_types_AtomicTxnBatchResult_committed_tag;
  r[ 0 ].result.committed.transaction_results.funcs.encode = encode_txns;
  r[ 0 ].leader_residence_us = 85U;
  r[ 1 ].seq_id              = 8U;
  r[ 1 ].which_result        = yuca_types_AtomicTxnBatchResult_not_committed_tag;
  r[ 1 ].result.not_committed.which_reason = yuca_types_NotCommitted_transaction_error_tag;
  r[ 1 ].result.not_committed.reason.transaction_error.index  = 1U;
  r[ 1 ].result.not_committed.reason.transaction_error.reason = yuca_types_TransactionErrorReason_INSUFFICIENT_FUNDS_FOR_FEE;
  r[ 1 ].leader_residence_us = 12U;
  r[ 2 ].seq_id              = 9U;
  r[ 2 ].which_result        = yuca_types_AtomicTxnBatchResult_not_committed_tag;
  r[ 2 ].result.not_committed.which_reason     = yuca_types_NotCommitted_scheduling_error_tag;
  r[ 2 ].result.not_committed.reason.scheduling_error = yuca_types_SchedulingError_POH_TIMEOUT;

  sched_msg_init( yuca_api_SchedulerMessageV0_multiple_atomic_txn_batch_result_tag );
  msg.versioned_msg.v0.msg.multiple_atomic_txn_batch_result.results.funcs.encode = encode_results;
  msg.versioned_msg.v0.msg.multiple_atomic_txn_batch_result.results.arg          = &ref;
  encode_eq( yuca_api_SchedulerMessage_fields, &msg, results_bytes, sizeof(results_bytes) );

  static results_t got;
  got = (results_t){0};
  pb_istream_t is = pb_istream_from_buffer( results_bytes, sizeof(results_bytes) );
  pb_istream_t v0, multi;
  FD_TEST( enter( &is, yuca_api_SchedulerMessage_v0_tag, &v0 ) );
  FD_TEST( enter( &v0, yuca_api_SchedulerMessageV0_multiple_atomic_txn_batch_result_tag, &multi ) );
  yuca_types_MultipleAtomicTxnBatchResult m = yuca_types_MultipleAtomicTxnBatchResult_init_zero;
  m.results.funcs.decode = decode_result;
  m.results.arg          = &got;
  FD_TEST( pb_decode( &multi, yuca_types_MultipleAtomicTxnBatchResult_fields, &m ) );
  FD_TEST( pb_close_string_substream( &v0, &multi ) && !v0.bytes_left );
  FD_TEST( pb_close_string_substream( &is, &v0 ) && !is.bytes_left );

  FD_TEST( got.res_cnt==3UL );
  for( ulong i=0UL; i<3UL; i++ ) {
    FD_TEST( got.res[ i ].seq_id==r[ i ].seq_id && got.res[ i ].which_result==r[ i ].which_result );
    FD_TEST( got.res[ i ].leader_residence_us==r[ i ].leader_residence_us );
  }
  FD_TEST( got.res[ 1 ].result.not_committed.which_reason==yuca_types_NotCommitted_transaction_error_tag );
  FD_TEST( got.res[ 1 ].result.not_committed.reason.transaction_error.index==1U );
  FD_TEST( got.res[ 1 ].result.not_committed.reason.transaction_error.reason==yuca_types_TransactionErrorReason_INSUFFICIENT_FUNDS_FOR_FEE );
  FD_TEST( got.res[ 2 ].result.not_committed.which_reason==yuca_types_NotCommitted_scheduling_error_tag );
  FD_TEST( got.res[ 2 ].result.not_committed.reason.scheduling_error==yuca_types_SchedulingError_POH_TIMEOUT );
  FD_TEST( got.txn_cnt==2UL );
  for( ulong i=0UL; i<2UL; i++ ) {
    FD_TEST( got.txn[ i ].cus_consumed==txn_ref[ i ].cus_consumed );
    FD_TEST( got.txn[ i ].feepayer_balance_lamports==txn_ref[ i ].feepayer_balance_lamports );
    FD_TEST( got.txn[ i ].loaded_accounts_data_size==txn_ref[ i ].loaded_accounts_data_size );
    FD_TEST( got.txn[ i ].execution_success==txn_ref[ i ].execution_success );
  }
}

static void
test_forward_bundles( void ) {
  fwd = (yuca_api_ForwardBundlesMessage)yuca_api_ForwardBundlesMessage_init_zero;
  fwd.which_msg = yuca_api_ForwardBundlesMessage_auth_proof_tag;
  fd_cstr_ncpy( fwd.msg.auth_proof.challenge_to_sign, "chal", sizeof(fwd.msg.auth_proof.challenge_to_sign) );
  fd_cstr_ncpy( fwd.msg.auth_proof.validator_pubkey,  "pub",  sizeof(fwd.msg.auth_proof.validator_pubkey)  );
  fd_cstr_ncpy( fwd.msg.auth_proof.signature,         "sig",  sizeof(fwd.msg.auth_proof.signature)         );
  encode_eq( yuca_api_ForwardBundlesMessage_fields, &fwd, fwd_proof_bytes, sizeof(fwd_proof_bytes) );
  decode_rt( yuca_api_ForwardBundlesMessage_fields, &fwd_out, sizeof(fwd_out), fwd_proof_bytes, sizeof(fwd_proof_bytes) );
  FD_TEST( fwd_out.which_msg==yuca_api_ForwardBundlesMessage_auth_proof_tag );

  fwd = (yuca_api_ForwardBundlesMessage)yuca_api_ForwardBundlesMessage_init_zero;
  fwd.which_msg = yuca_api_ForwardBundlesMessage_forwarded_bundle_tag;
  yuca_types_ForwardedBundle * fb = &fwd.msg.forwarded_bundle;
  fb->packets_count = 2;
  fb->packets[ 0 ].data.size = 3; fb->packets[ 0 ].data.bytes[ 0 ] = 1; fb->packets[ 0 ].data.bytes[ 1 ] = 2; fb->packets[ 0 ].data.bytes[ 2 ] = 3;
  fb->packets[ 0 ].has_meta  = 1; fb->packets[ 0 ].meta.size = 3UL;
  fb->packets[ 1 ].data.size = 2; fb->packets[ 1 ].data.bytes[ 0 ] = 4; fb->packets[ 1 ].data.bytes[ 1 ] = 5;
  fb->packets[ 1 ].has_meta  = 1; fb->packets[ 1 ].meta.size = 2UL;
  fb->packets[ 1 ].meta.has_flags = 1; fb->packets[ 1 ].meta.flags.revert_on_error = 1;
  fb->bundle_id  = 4242UL;
  fb->commission = 5U;
  fd_cstr_ncpy( fb->commission_pubkey, "key", sizeof(fb->commission_pubkey) );
  encode_eq( yuca_api_ForwardBundlesMessage_fields, &fwd, fwd_bundle_bytes, sizeof(fwd_bundle_bytes) );
  decode_rt( yuca_api_ForwardBundlesMessage_fields, &fwd_out, sizeof(fwd_out), fwd_bundle_bytes, sizeof(fwd_bundle_bytes) );
  fb = &fwd_out.msg.forwarded_bundle;
  FD_TEST( fb->packets_count==2 && fb->bundle_id==4242UL && fb->packets[ 1 ].meta.flags.revert_on_error );
}

static void
test_requests( void ) {
  /* both requests are empty messages: nothing on the wire */
  yuca_api_AuthChallengeRequest challenge_req = yuca_api_AuthChallengeRequest_init_zero;
  yuca_api_ConfigRequest        config_req    = yuca_api_ConfigRequest_init_zero;
  encode_eq( yuca_api_AuthChallengeRequest_fields, &challenge_req, (uchar const *)"", 0UL );
  encode_eq( yuca_api_ConfigRequest_fields,        &config_req,    (uchar const *)"", 0UL );
}

static void
test_received( void ) {
  static yuca_api_AuthChallengeResponse challenge;
  decode_rt( yuca_api_AuthChallengeResponse_fields, &challenge, sizeof(challenge), challenge_bytes, sizeof(challenge_bytes) );
  FD_TEST( !strcmp( challenge.challenge_to_sign, "challenge-1" ) );

  static yuca_api_ConfigResponse config;
  decode_rt( yuca_api_ConfigResponse_fields, &config, sizeof(config), config_bytes, sizeof(config_bytes) );
  yuca_types_YucaConfig const * c = &config.yuca_config;
  FD_TEST( config.has_yuca_config && c->has_tpu_sock && c->has_tpu_fwd_sock );
  FD_TEST( !strcmp( c->tpu_sock.ip,     "10.0.0.1" ) && c->tpu_sock.port==8003U     );
  FD_TEST( !strcmp( c->tpu_fwd_sock.ip, "10.0.0.1" ) && c->tpu_fwd_sock.port==8004U );
  FD_TEST( c->shred_socks_count==2 );
  FD_TEST( !strcmp( c->shred_socks[ 0 ].ip, "10.0.0.2"    ) && c->shred_socks[ 0 ].port==8001U );
  FD_TEST( !strcmp( c->shred_socks[ 1 ].ip, "2001:db8::1" ) && c->shred_socks[ 1 ].port==8002U );

  static yuca_api_SchedulerResponse resp;
  decode_rt( yuca_api_SchedulerResponse_fields, &resp, sizeof(resp), ping_bytes, sizeof(ping_bytes) );
  FD_TEST( resp.which_versioned_msg==yuca_api_SchedulerResponse_v0_tag );
  FD_TEST( resp.versioned_msg.v0.which_resp==yuca_api_SchedulerResponseV0_ping_tag );
  FD_TEST( resp.versioned_msg.v0.resp.ping.id==3735928559U );

  decode_rt( yuca_api_SchedulerResponse_fields, &resp, sizeof(resp), builder_hb_bytes, sizeof(builder_hb_bytes) );
  FD_TEST( resp.versioned_msg.v0.which_resp==yuca_api_SchedulerResponseV0_heart_beat_tag );
  FD_TEST( resp.versioned_msg.v0.resp.heart_beat.time_sent_microseconds==1760000000123456UL );
  FD_TEST( resp.versioned_msg.v0.resp.heart_beat.standby );

  static yuca_api_ForwardBundlesAck ack;
  decode_rt( yuca_api_ForwardBundlesAck_fields, &ack, sizeof(ack), ack_bytes, sizeof(ack_bytes) );
  FD_TEST( ack.bundles_received==300UL );
}

/* The batches the builder sends, read packet by packet (callbacks, so
   by tag as for the results).  pkt_data is a test packet's payload,
   (seed*31+i*7) mod 256. */

typedef struct {
  ulong seed;
  ulong sz;
  int   simple_vote_tx;
  int   revert_on_error;
} pkt_t;

typedef struct {
  uint  seq_id;
  ulong max_schedule_slot;
  ulong pkt_cnt;
  pkt_t pkt[ 3 ];
} batch_t;

typedef struct {
  ulong   batch_cnt;
  batch_t batch[ 2 ];
} batches_t;

static batches_t const batches_ref = {
  .batch_cnt = 2UL,
  .batch = {
    { .seq_id = 7U, .max_schedule_slot = 312000124UL, .pkt_cnt = 2UL,
      .pkt = { { .seed = 1UL, .sz = 3UL }, { .seed = 2UL, .sz = 150UL, .revert_on_error = 1 } } },
    { .seq_id = 8U, .max_schedule_slot = 312000125UL, .pkt_cnt = 1UL,
      .pkt = { { .seed = 3UL, .sz = 5UL, .simple_vote_tx = 1 } } }
  }
};

static void
pkt_data( uchar * out,
          ulong   seed,
          ulong   sz ) {
  for( ulong i=0UL; i<sz; i++ ) out[ i ] = (uchar)( seed*31UL + i*7UL );
}

static bool
decode_packet( pb_istream_t *     stream,
               pb_field_t const * field,
               void **            arg ) {
  (void)field;
  batch_t * batch = *arg;
  if( batch->pkt_cnt>=3UL ) return 0;
  static yuca_types_Packet p;
  p = (yuca_types_Packet)yuca_types_Packet_init_zero;
  if( !pb_decode( stream, yuca_types_Packet_fields, &p ) ) return 0;

  /* a packet decodes only as the payload it was built from */
  uchar expect[ 256 ];
  pkt_t * pkt = batch->pkt + batch->pkt_cnt++;
  if( !p.has_meta || !p.meta.has_flags || p.data.size!=p.meta.size || p.data.size>sizeof(expect) ) return 0;
  pkt->sz              = p.data.size;
  pkt->simple_vote_tx  = p.meta.flags.simple_vote_tx;
  pkt->revert_on_error = p.meta.flags.revert_on_error;
  pkt->seed            = ULONG_MAX;
  for( ulong seed=1UL; seed<=3UL; seed++ ) {
    pkt_data( expect, seed, pkt->sz );
    if( fd_memeq( expect, p.data.bytes, pkt->sz ) ) pkt->seed = seed;
  }
  return 1;
}

static bool
decode_batch( pb_istream_t *     stream,
              pb_field_t const * field,
              void **            arg ) {
  (void)field;
  batches_t * batches = *arg;
  if( batches->batch_cnt>=2UL ) return 0;
  batch_t * batch = batches->batch + batches->batch_cnt++;
  yuca_types_AtomicTxnBatch b = yuca_types_AtomicTxnBatch_init_zero;
  b.packets.funcs.decode = decode_packet;
  b.packets.arg          = batch;
  if( !pb_decode( stream, yuca_types_AtomicTxnBatch_fields, &b ) ) return 0;
  batch->seq_id            = b.seq_id;
  batch->max_schedule_slot = b.max_schedule_slot;
  return 1;
}

static void
test_batches( void ) {
  batches_t got = {0};
  pb_istream_t is = pb_istream_from_buffer( batches_bytes, sizeof(batches_bytes) );
  pb_istream_t v0, multi;
  FD_TEST( enter( &is, yuca_api_SchedulerResponse_v0_tag, &v0 ) );
  FD_TEST( enter( &v0, yuca_api_SchedulerResponseV0_multiple_atomic_txn_batch_tag, &multi ) );
  yuca_types_MultipleAtomicTxnBatch m = yuca_types_MultipleAtomicTxnBatch_init_zero;
  m.batches.funcs.decode = decode_batch;
  m.batches.arg          = &got;
  FD_TEST( pb_decode( &multi, yuca_types_MultipleAtomicTxnBatch_fields, &m ) );
  FD_TEST( pb_close_string_substream( &v0, &multi ) && !v0.bytes_left );
  FD_TEST( pb_close_string_substream( &is, &v0 ) && !is.bytes_left );

  FD_TEST( got.batch_cnt==batches_ref.batch_cnt );
  for( ulong i=0UL; i<got.batch_cnt; i++ ) {
    batch_t const * a = got.batch+i;
    batch_t const * b = batches_ref.batch+i;
    FD_TEST( a->seq_id==b->seq_id && a->max_schedule_slot==b->max_schedule_slot && a->pkt_cnt==b->pkt_cnt );
    for( ulong j=0UL; j<a->pkt_cnt; j++ ) {
      FD_TEST( a->pkt[ j ].seed==b->pkt[ j ].seed && a->pkt[ j ].sz==b->pkt[ j ].sz );
      FD_TEST( a->pkt[ j ].simple_vote_tx==b->pkt[ j ].simple_vote_tx && a->pkt[ j ].revert_on_error==b->pkt[ j ].revert_on_error );
    }
  }
}

/* A packet's data holds at most 4096 bytes (yuca_types.options):
   one more fails the decode instead of overrunning the buffer. */

static int
decode_packet_of( ulong sz ) {
  static uchar wire[ 4100UL ];
  wire[ 0 ] = 0x0a;                               /* data, length delimited */
  wire[ 1 ] = (uchar)( 0x80UL | ( sz & 0x7fUL ) ); /* sz in two varint bytes */
  wire[ 2 ] = (uchar)( sz>>7 );
  memset( wire+3, 0xab, sz );
  static yuca_types_Packet p;
  p = (yuca_types_Packet)yuca_types_Packet_init_zero;
  pb_istream_t is = pb_istream_from_buffer( wire, 3UL+sz );
  return pb_decode( &is, yuca_types_Packet_fields, &p ) && p.data.size==sz && p.data.bytes[ sz-1UL ]==0xab;
}

static void
test_packet_bound( void ) {
  FD_TEST(  decode_packet_of( 4096UL ) );
  FD_TEST( !decode_packet_of( 4097UL ) );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  test_sched_msg();
  test_results();
  test_forward_bundles();
  test_requests();
  test_received();
  test_batches();
  test_packet_bound();

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
