/* fd_yucacl_bundle.c forwards the Jito bundles the bundle tile tees to
   the active builder, on ForwardBundles streams open on each session
   (see fd_yucacl_private.h): opening them, queueing a bundle, and
   writing the queue in order while a stream takes the head whole. */

#include "fd_yucacl_private.h"
#include "../../third_party/nanopb/pb_encode.h"
#include "../../third_party/nanopb/pb_decode.h"

static char const path_bundles[] = "/yuca_api.YucaApi/ForwardBundles";

static int
fd_yucacl_bundle_live( fd_yucacl_session_t const * sess ) {
  return sess->live && sess->stream;
}

/* fd_yucacl_bundle_active returns the active session if its scheduler
   stream is live, else NULL */

static fd_yucacl_session_t *
fd_yucacl_bundle_active( fd_yucacl_tile_t * ctx ) {
  if( FD_UNLIKELY( ctx->active_idx==ULONG_MAX ) ) return NULL;
  fd_yucacl_session_t * sess = &ctx->session[ ctx->active_idx ];
  return fd_yucacl_bundle_live( sess ) ? sess : NULL;
}

static void
fd_yucacl_bundle_pop( fd_yucacl_tile_t * ctx ) {
  ctx->bundle_head      = (ctx->bundle_head+1UL) % FD_YUCACL_BUNDLE_QUEUE_DEPTH;
  ctx->bundle_cnt--;
  ctx->bundle_pb_sz     = 0UL;
  ctx->bundle_full_mask = 0UL;
}

void
fd_yucacl_bundle_push( fd_yucacl_tile_t *         ctx,
                       fd_yucacl_bundle_t const * bundle ) {
  ulong txn_cnt = bundle->txn_cnt;
  int   ok      = txn_cnt && txn_cnt<=FD_YUCACL_BUNDLE_TXN_MAX;
  for( ulong i=0UL; ok && i<txn_cnt; i++ ) ok = bundle->txn[ i ].payload_sz && bundle->txn[ i ].payload_sz<=FD_TXN_MTU;
  if( FD_UNLIKELY( !ok ) ) {
    FD_LOG_WARNING(( "yucacl: dropping bundle %lu: %lu transactions, or one empty or over %lu bytes", bundle->bundle_id, txn_cnt, FD_TXN_MTU ));
    ctx->metrics.bundle_dropped[ FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_V_MALFORMED_IDX ]++;
    return;
  }
  if( FD_UNLIKELY( !fd_yucacl_bundle_active( ctx ) ) ) {
    ctx->metrics.bundle_dropped[ FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_V_NO_SESSION_IDX ]++;
    return;
  }
  if( FD_UNLIKELY( ctx->bundle_cnt==FD_YUCACL_BUNDLE_QUEUE_DEPTH ) ) {
    fd_yucacl_bundle_pop( ctx );
    ctx->metrics.bundle_dropped[ FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_V_QUEUE_FULL_IDX ]++;
  }
  fd_yucacl_bundle_t * slot = &ctx->bundle_queue[ (ctx->bundle_head+ctx->bundle_cnt) % FD_YUCACL_BUNDLE_QUEUE_DEPTH ];
  slot->bundle_id      = bundle->bundle_id;
  slot->txn_cnt        = txn_cnt;
  slot->commission     = bundle->commission;
  slot->be_rx_delay_us = bundle->be_rx_delay_us;
  slot->rx_ns          = bundle->rx_ns;
  fd_memcpy( slot->commission_pubkey, bundle->commission_pubkey, 32UL );
  for( ulong i=0UL; i<txn_cnt; i++ ) {
    slot->txn[ i ].payload_sz = bundle->txn[ i ].payload_sz;
    fd_memcpy( slot->txn[ i ].payload, bundle->txn[ i ].payload, bundle->txn[ i ].payload_sz );
  }
  ctx->bundle_cnt++;
}

/* fd_yucacl_bundle_encode encodes the queue head as a
   ForwardBundlesMessage into bundle_pb, its hold_us measured to now.
   Returns its size, 0 if it does not encode.  The ForwardedBundle is
   encoded as the member it is, not through the message's union, which
   the ForwardedTransactions member makes twice its size to zero. */

static ulong
fd_yucacl_bundle_encode( fd_yucacl_tile_t * ctx,
                         long               now ) {
  fd_yucacl_bundle_t const * bundle = &ctx->bundle_queue[ ctx->bundle_head ];
  yuca_types_ForwardedBundle fb[1] = { yuca_types_ForwardedBundle_init_zero };
  fb->packets_count = (pb_size_t)bundle->txn_cnt;
  for( ulong i=0UL; i<bundle->txn_cnt; i++ ) {
    ulong               sz  = bundle->txn[ i ].payload_sz;
    yuca_types_Packet * pkt = &fb->packets[ i ];
    pkt->data.size = (pb_size_t)sz;
    fd_memcpy( pkt->data.bytes, bundle->txn[ i ].payload, sz );
    pkt->has_meta                   = 1;
    pkt->meta.size                  = sz;
    pkt->meta.has_flags             = 1;
    pkt->meta.flags.simple_vote_tx  = 0;
    pkt->meta.flags.revert_on_error = 1;
  }
  fb->bundle_id  = bundle->bundle_id;
  fb->commission = bundle->commission;
  fd_base58_encode_32( bundle->commission_pubkey, NULL, fb->commission_pubkey );
  fb->be_rx_delay_us = bundle->be_rx_delay_us;
  fb->hold_us        = bundle->rx_ns ? (uint)fd_ulong_min( (ulong)fd_long_max( now-bundle->rx_ns, 0L )/1000UL, UINT_MAX ) : 0U;

  pb_ostream_t os = pb_ostream_from_buffer( ctx->bundle_pb, sizeof(ctx->bundle_pb) );
  if( FD_UNLIKELY( !pb_encode_tag( &os, PB_WT_STRING, yuca_api_ForwardBundlesMessage_forwarded_bundle_tag ) ||
                   !pb_encode_submessage( &os, &yuca_types_ForwardedBundle_msg, fb ) ) ) return 0UL;
  return os.bytes_written;
}

/* fd_yucacl_bundle_send writes the queue head on the next stream of
   sess, round robin, that takes it whole now.  A stream whose own
   window is too small is skipped, counted once per bundle.  Pops the
   head it wrote, or that does not encode. */

static void
fd_yucacl_bundle_send( fd_yucacl_tile_t *    ctx,
                       fd_yucacl_session_t * sess,
                       long                  now ) {
  if( FD_UNLIKELY( !ctx->bundle_pb_sz ) ) {
    ctx->bundle_pb_sz = fd_yucacl_bundle_encode( ctx, now );
    if( FD_UNLIKELY( !ctx->bundle_pb_sz ) ) {
      FD_LOG_WARNING(( "yucacl: dropping bundle %lu: it does not encode", ctx->bundle_queue[ ctx->bundle_head ].bundle_id ));
      ctx->metrics.bundle_dropped[ FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_V_MALFORMED_IDX ]++;
      fd_yucacl_bundle_pop( ctx );
      return;
    }
  }
  for( ulong k=0UL; k<ctx->bundle_stream_cnt; k++ ) {
    ulong                 i = (sess->bundle_next+k) % ctx->bundle_stream_cnt;
    fd_grpc_h2_stream_t * s = sess->bundle_stream[ i ];
    if( FD_UNLIKELY( !s ) ) continue;
    int fits = fd_grpc_client_stream_send_fits( sess->grpc_client, s, ctx->bundle_pb_sz, FD_YUCACL_BUNDLE_CONN_RESERVE );
    if( FD_UNLIKELY( fits<0 ) ) {
      if( !fd_ulong_extract_bit( ctx->bundle_full_mask, (int)i ) ) ctx->metrics.bundle_stream_full[ i ]++;
      ctx->bundle_full_mask = fd_ulong_set_bit( ctx->bundle_full_mask, (int)i );
      continue;
    }
    if( FD_UNLIKELY( !fits ) ) return; /* the client, not this stream, is busy */
    if( FD_UNLIKELY( !fd_grpc_client_stream_send_msg1( sess->grpc_client, s, ctx->bundle_pb, ctx->bundle_pb_sz ) ) ) return;
    ctx->metrics.bundle_sent[ i ]++;
    sess->bundle_next = i+1UL;
    fd_yucacl_bundle_pop( ctx );
    return;
  }
}

int
fd_yucacl_bundle_step( fd_yucacl_session_t * sess,
                       long                  now ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  if( FD_UNLIKELY( !fd_yucacl_bundle_live( sess ) ) ) return 0;
  int busy = 0;

  /* Open one due stream, its first message the session's proof */
  for( ulong i=0UL; i<ctx->bundle_stream_cnt; i++ ) {
    if( FD_LIKELY( sess->bundle_stream[ i ] || now<sess->bundle_reopen[ i ] ) ) continue;
    if( FD_UNLIKELY( fd_grpc_client_request_is_blocked( sess->grpc_client ) ) ) break;
    yuca_api_ForwardBundlesMessage msg = yuca_api_ForwardBundlesMessage_init_zero;
    msg.which_msg      = yuca_api_ForwardBundlesMessage_auth_proof_tag;
    msg.msg.auth_proof = sess->proof;
    sess->bundle_stream[ i ] = fd_grpc_client_request_start( sess->grpc_client, path_bundles, sizeof(path_bundles)-1UL, FD_YUCACL_REQ_BUNDLE+i,
                                                             &yuca_api_ForwardBundlesMessage_msg, &msg, NULL, 0UL, 1 );
    if( FD_UNLIKELY( !sess->bundle_stream[ i ] ) ) {
      sess->bundle_reopen[ i ] = now + FD_YUCACL_BUNDLE_REOPEN_NS;
      break;
    }
    ctx->metrics.bundle_stream_opened[ i ]++;
    busy = 1;
    break;
  }

  /* The queue goes to the active session only */
  while( sess->idx==ctx->active_idx && ctx->bundle_cnt ) {
    ulong cnt = ctx->bundle_cnt;
    fd_yucacl_bundle_send( ctx, sess, now );
    if( cnt==ctx->bundle_cnt ) break;
    busy = 1;
  }
  return busy;
}

long
fd_yucacl_bundle_deadline( fd_yucacl_tile_t const * ctx,
                           long                     now ) {
  long deadline = LONG_MAX;
  for( ulong s=0UL; s<ctx->session_cnt; s++ ) {
    fd_yucacl_session_t const * sess = &ctx->session[ s ];
    if( !fd_yucacl_bundle_live( sess ) ) continue;
    for( ulong i=0UL; i<ctx->bundle_stream_cnt; i++ ) {
      if( !sess->bundle_stream[ i ] && sess->bundle_reopen[ i ]>now ) deadline = fd_long_min( deadline, sess->bundle_reopen[ i ] );
    }
  }
  return deadline;
}

void
fd_yucacl_bundle_close( fd_yucacl_session_t * sess ) {
  for( ulong i=0UL; i<FD_YUCACL_BUNDLE_STREAM_MAX; i++ ) {
    sess->bundle_stream[ i ] = NULL;
    sess->bundle_reopen[ i ] = 0L;
  }
}

void
fd_yucacl_bundle_rx_msg( fd_yucacl_session_t * sess,
                         ulong                 request_ctx,
                         uchar const *         protobuf,
                         ulong                 protobuf_sz ) {
  yuca_api_ForwardBundlesAck ack = yuca_api_ForwardBundlesAck_init_zero;
  pb_istream_t is = pb_istream_from_buffer( protobuf, protobuf_sz );
  if( FD_LIKELY( pb_decode( &is, &yuca_api_ForwardBundlesAck_msg, &ack ) ) ) {
    FD_LOG_INFO(( "yucacl: builder %lu ends bundle stream %lu after %lu bundles", sess->idx, request_ctx-FD_YUCACL_REQ_BUNDLE, ack.bundles_received ));
  }
}

void
fd_yucacl_bundle_rx_end( fd_yucacl_session_t *       sess,
                         ulong                       request_ctx,
                         fd_grpc_resp_hdrs_t const * resp ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  ulong              i   = request_ctx-FD_YUCACL_REQ_BUNDLE;
  if( FD_UNLIKELY( resp->h2_status!=200 || resp->grpc_status!=FD_GRPC_STATUS_OK ) ) {
    FD_LOG_WARNING(( "yucacl: bundle stream %lu of builder %lu ended (HTTP status %u, gRPC status %u-%s): %.*s",
                     i, sess->idx, resp->h2_status, resp->grpc_status, fd_grpc_status_cstr( resp->grpc_status ), (int)resp->grpc_msg_len, resp->grpc_msg ));
  }
  sess->bundle_stream[ i ] = NULL;
  sess->bundle_reopen[ i ] = fd_yucacl_now( ctx ) + FD_YUCACL_BUNDLE_REOPEN_NS;
  ctx->metrics.bundle_stream_ended[ i ]++;
}
