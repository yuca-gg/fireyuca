/* The yucacl_ctl topology object (fd_yucacl_ctl.h) */

#include "fd_yucacl_ctl.h"
#include "../topo/fd_topo.h"

static ulong
yucacl_ctl_footprint( fd_topo_t const *     topo FD_FN_UNUSED,
                      fd_topo_obj_t const * obj  FD_FN_UNUSED ) {
  return sizeof(fd_yucacl_ctl_t);
}

static ulong
yucacl_ctl_align( fd_topo_t const *     topo FD_FN_UNUSED,
                  fd_topo_obj_t const * obj  FD_FN_UNUSED ) {
  return alignof(fd_yucacl_ctl_t);
}

static void
yucacl_ctl_new( fd_topo_t const *     topo,
                fd_topo_obj_t const * obj ) {
  fd_yucacl_ctl_init( fd_topo_obj_laddr( topo, obj->id ) );
}

fd_topo_obj_callbacks_t fd_obj_cb_yucacl_ctl = {
  .name      = "yucacl_ctl",
  .footprint = yucacl_ctl_footprint,
  .align     = yucacl_ctl_align,
  .new       = yucacl_ctl_new,
};
