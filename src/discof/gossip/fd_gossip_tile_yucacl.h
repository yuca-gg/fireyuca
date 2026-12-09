#ifndef HEADER_fd_src_discof_gossip_fd_gossip_tile_yucacl_h
#define HEADER_fd_src_discof_gossip_fd_gossip_tile_yucacl_h

/* yucacl part of the gossip tile, included once by fd_gossip_tile.c.
   While the yucacl tile has a live session with its block builder,
   gossip advertises the builder's TPU (yucacl_gossip, see
   disco/yucacl/fd_yucacl.h) as this validator's, so that senders reach
   the builder; then this validator's own again.  The client id stays
   this validator's. */

#include "fd_gossip_tile.h"
#include "../../disco/yucacl/fd_yucacl.h"

/* Defined in flamenco/gossip/fd_gossip_yucacl.c.
   fd_gossip_set_my_sockets replaces the sockets of our ContactInfo and
   refreshes it.  fd_gossip_my_contact_info returns our ContactInfo. */

void
fd_gossip_set_my_sockets( fd_gossip_t *              gossip,
                          fd_gossip_socket_t const * sockets );

fd_gossip_contact_info_t const *
fd_gossip_my_contact_info( fd_gossip_t const * gossip );

/* In kind of the yucacl_gossip link.  Outside the upstream IN_KIND_*
   range so a new upstream kind never collides with it. */

#define IN_KIND_YUCACL_GOSSIP (64)

/* fd_gossip_tile_yucacl_frag handles a frag of yucacl_gossip: the
   builder's base TPU sockets advertised as TPU and TPU forwards, and
   the QUIC sockets at their ports+6, or, all zero, the sockets this
   validator advertised at boot (ctx->my_contact_info keeps them). */

static void
fd_gossip_tile_yucacl_frag( fd_gossip_tile_ctx_t * ctx,
                            ulong                  in_idx,
                            ulong                  chunk,
                            ulong                  sz ) {
  if( FD_UNLIKELY( sz!=sizeof(fd_yucacl_gossip_t) ) ) {
    FD_LOG_WARNING(( "ignoring a yucacl_gossip frag of %lu bytes", sz ));
    return;
  }
  fd_yucacl_gossip_t const * adv = fd_chunk_to_laddr_const( ctx->in[ in_idx ].mem, chunk );
  fd_gossip_socket_t s[ FD_GOSSIP_CONTACT_INFO_SOCKET_CNT ];
  fd_memcpy( s, ctx->my_contact_info->sockets, sizeof(s) );
  if( adv->tpu.addr ) {
    ushort tpu_port     = fd_ushort_bswap( adv->tpu.port     );
    ushort tpu_fwd_port = fd_ushort_bswap( adv->tpu_fwd.port );
    if( FD_UNLIKELY( !tpu_port || !tpu_fwd_port || !adv->tpu_fwd.addr || tpu_port>USHORT_MAX-6U || tpu_fwd_port>USHORT_MAX-6U ) ) {
      FD_LOG_WARNING(( "ignoring the builder TPU " FD_IP4_ADDR_FMT ":%hu, forwards " FD_IP4_ADDR_FMT ":%hu: no room for the QUIC ports",
                       FD_IP4_ADDR_FMT_ARGS( adv->tpu.addr ), tpu_port, FD_IP4_ADDR_FMT_ARGS( adv->tpu_fwd.addr ), tpu_fwd_port ));
      return;
    }
    s[ FD_GOSSIP_CONTACT_INFO_SOCKET_TPU               ] = (fd_gossip_socket_t){ .ip4 = adv->tpu.addr,     .port = adv->tpu.port     };
    s[ FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_FORWARDS      ] = (fd_gossip_socket_t){ .ip4 = adv->tpu_fwd.addr, .port = adv->tpu_fwd.port };
    s[ FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_QUIC          ] = (fd_gossip_socket_t){ .ip4 = adv->tpu.addr,     .port = fd_ushort_bswap( (ushort)( tpu_port    +6U ) ) };
    s[ FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_FORWARDS_QUIC ] = (fd_gossip_socket_t){ .ip4 = adv->tpu_fwd.addr, .port = fd_ushort_bswap( (ushort)( tpu_fwd_port+6U ) ) };
  }
  fd_gossip_set_my_sockets( ctx->gossip, s );
}

#endif /* HEADER_fd_src_discof_gossip_fd_gossip_tile_yucacl_h */
