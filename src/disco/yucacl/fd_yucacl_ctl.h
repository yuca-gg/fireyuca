#ifndef HEADER_fd_src_disco_yucacl_fd_yucacl_ctl_h
#define HEADER_fd_src_disco_yucacl_fd_yucacl_ctl_h

/* The runtime control of the yucacl tile: set-yucacl and get-yucacl.
   It is carried over the adminctl ring.  The command
   sends an fd_yucacl_ctl_msg_t as FD_ADMINCTL_CMD_YUCACL to the admin
   tile (fd_adminctl.h), which hands its request to the yucacl tile
   through the yucacl_ctl object and answers with the tile's reply.

   The handshake, on state:
     IDLE     the admin tile may write req, then sets REQUEST
     REQUEST  the yucacl tile applies req from housekeeping, writes
              reply, then sets DONE
     DONE     the admin tile copies reply out, then sets IDLE
   Each field has one writer at a time: req is the admin tile's while
   IDLE, reply the yucacl tile's while REQUEST.  The admin tile serves
   one adminctl command at a time, so it is the only writer of a
   request, and a set-yucacl never runs inside a set-identity. */

#include "../../util/log/fd_log.h"
#include "../../util/net/fd_net_headers.h"
#include "../../util/net/fd_ip4.h"
#include "../../waltz/http/fd_url.h"

#define FD_YUCACL_CTL_ALIGN (128UL)

#define FD_YUCACL_CTL_STATE_IDLE    (0UL)
#define FD_YUCACL_CTL_STATE_REQUEST (1UL)
#define FD_YUCACL_CTL_STATE_DONE    (2UL)

#define FD_YUCACL_CTL_CMD_ENABLE  (1UL<<0) /* req.enable */
#define FD_YUCACL_CTL_CMD_BUILDER (1UL<<1) /* req.builder's address */

#define FD_YUCACL_CTL_BUILDER_MAX (2UL) /* the primary and the secondary */
#define FD_YUCACL_CTL_ERR_MAX     (128UL)

/* Session states (the State gauge, get-yucacl) */

#define FD_YUCACL_STATE_DISCONNECTED   (0UL)
#define FD_YUCACL_STATE_CONNECTING     (1UL)
#define FD_YUCACL_STATE_AUTHENTICATING (2UL)
#define FD_YUCACL_STATE_LIVE           (3UL) /* the builder accepted the proof */
#define FD_YUCACL_STATE_HEALTHY        (4UL) /* live, and its config came on this connection: it can be the active one */

/* The TPU gossip advertises (the TpuAdvert gauge, get-yucacl) */

#define FD_YUCACL_ADVERT_OWN     (0UL) /* this validator's own TPU */
#define FD_YUCACL_ADVERT_PENDING (1UL) /* a builder's, gossip has not taken it yet */
#define FD_YUCACL_ADVERT_BUILDER (2UL) /* a builder's, taken by gossip */

struct fd_yucacl_ctl_req {
  ulong  cmd;                      /* FD_YUCACL_CTL_CMD_*, 0 to read the status only */
  ulong  enable;                   /* CMD_ENABLE: 1 enable, 0 disable */
  ulong  builder;                  /* CMD_BUILDER: 0 the primary, 1 the secondary */
  char   url [ FD_URL_MAX      ];  /* CMD_BUILDER: as the operator gave it */
  char   host[ FD_FQDN_BUF_MAX ];  /* CMD_BUILDER: its host, the gRPC authority */
  uint   ip4;                      /* CMD_BUILDER: resolved by the command, network byte order */
  ushort port;                     /* CMD_BUILDER: network byte order */
};

typedef struct fd_yucacl_ctl_req fd_yucacl_ctl_req_t;

struct fd_yucacl_ctl_builder {
  char   url[ FD_URL_MAX ];        /* "" if not configured */
  uint   ip4;                      /* network byte order */
  ushort port;                     /* network byte order */
  uchar  state;                    /* FD_YUCACL_STATE_* */
  uchar  standby;                  /* its last BuilderHeartBeat said standby */
};

typedef struct fd_yucacl_ctl_builder fd_yucacl_ctl_builder_t;

struct fd_yucacl_ctl_reply {
  ulong                   ok;                             /* the request was applied */
  char                    error[ FD_YUCACL_CTL_ERR_MAX ]; /* why not, when !ok */
  ulong                   enabled;
  ulong                   builder_cnt;
  fd_yucacl_ctl_builder_t builder[ FD_YUCACL_CTL_BUILDER_MAX ];
  ulong                   active;                         /* the active builder, ULONG_MAX if none */
  ulong                   tpu_advert;                     /* FD_YUCACL_ADVERT_* */
  fd_ip4_port_t           tpu;                            /* the builder TPU gossip advertises, 0 if its own */
  fd_ip4_port_t           tpu_fwd;
};

typedef struct fd_yucacl_ctl_reply fd_yucacl_ctl_reply_t;

/* fd_yucacl_ctl_msg_t is the adminctl payload of FD_ADMINCTL_CMD_YUCACL
   both ways: the command fills version and req, the admin tile answers
   with it and reply filled. */

#define FD_YUCACL_CTL_MSG_VERSION (1UL)

struct fd_yucacl_ctl_msg {
  ulong                 version; /* ==FD_YUCACL_CTL_MSG_VERSION */
  fd_yucacl_ctl_req_t   req;
  fd_yucacl_ctl_reply_t reply;
};

typedef struct fd_yucacl_ctl_msg fd_yucacl_ctl_msg_t;

struct __attribute__((aligned(FD_YUCACL_CTL_ALIGN))) fd_yucacl_ctl {
  ulong                 state;
  fd_yucacl_ctl_req_t   req;
  fd_yucacl_ctl_reply_t reply;
};

typedef struct fd_yucacl_ctl fd_yucacl_ctl_t;

FD_PROTOTYPES_BEGIN

/* fd_yucacl_builder_addr_ok returns 1 if a builder can be at ip4 and
   port (network byte order): neither 0.0.0.0, multicast nor broadcast,
   and a port, as a builder config's sockets must be
   (fd_yucacl_fanout.c).  The tile refuses another at boot, set-yucacl
   at run time. */

FD_FN_CONST static inline int
fd_yucacl_builder_addr_ok( uint   ip4,
                           ushort port ) {
  return ip4 && !fd_ip4_addr_is_mcast( ip4 ) && !fd_ip4_addr_is_bcast( ip4 ) && port;
}

/* fd_yucacl_ctl_init formats mem as an idle control */

static inline fd_yucacl_ctl_t *
fd_yucacl_ctl_init( void * mem ) {
  fd_yucacl_ctl_t * ctl = (fd_yucacl_ctl_t *)mem;
  memset( ctl, 0, sizeof(fd_yucacl_ctl_t) );
  return ctl;
}

/* The admin tile's side.  fd_yucacl_ctl_request hands req to the
   yucacl tile; ctl is IDLE.  fd_yucacl_ctl_reply_take copies the
   tile's reply to out, makes ctl IDLE and returns 1 once the tile
   answered, else returns 0. */

static inline void
fd_yucacl_ctl_request( fd_yucacl_ctl_t *           ctl,
                       fd_yucacl_ctl_req_t const * req ) {
  FD_TEST( FD_VOLATILE_CONST( ctl->state )==FD_YUCACL_CTL_STATE_IDLE );
  ctl->req = *req;
  FD_COMPILER_MFENCE();
  FD_VOLATILE( ctl->state ) = FD_YUCACL_CTL_STATE_REQUEST;
}

static inline int
fd_yucacl_ctl_reply_take( fd_yucacl_ctl_t *       ctl,
                          fd_yucacl_ctl_reply_t * out ) {
  if( FD_VOLATILE_CONST( ctl->state )!=FD_YUCACL_CTL_STATE_DONE ) return 0;
  FD_COMPILER_MFENCE();
  *out = ctl->reply;
  FD_COMPILER_MFENCE();
  FD_VOLATILE( ctl->state ) = FD_YUCACL_CTL_STATE_IDLE;
  return 1;
}

/* The yucacl tile's side.  fd_yucacl_ctl_pending returns the request
   waiting, NULL if none.  fd_yucacl_ctl_done publishes ctl->reply, the
   answer to it. */

static inline fd_yucacl_ctl_req_t const *
fd_yucacl_ctl_pending( fd_yucacl_ctl_t * ctl ) {
  if( FD_LIKELY( FD_VOLATILE_CONST( ctl->state )!=FD_YUCACL_CTL_STATE_REQUEST ) ) return NULL;
  FD_COMPILER_MFENCE();
  return &ctl->req;
}

static inline void
fd_yucacl_ctl_done( fd_yucacl_ctl_t * ctl ) {
  FD_COMPILER_MFENCE();
  FD_VOLATILE( ctl->state ) = FD_YUCACL_CTL_STATE_DONE;
}

FD_PROTOTYPES_END

#endif /* HEADER_fd_src_disco_yucacl_fd_yucacl_ctl_h */
