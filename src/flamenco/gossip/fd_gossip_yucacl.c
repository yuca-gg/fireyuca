/* yucacl part of fd_gossip, declared by the gossip tile
   (discof/gossip/fd_gossip_tile_yucacl.h).  Included once by
   fd_gossip.c. */

void
fd_gossip_set_my_sockets( fd_gossip_t *              gossip,
                          fd_gossip_socket_t const * sockets ) {
  fd_memcpy( gossip->my_contact_info.ci->contact_info->sockets, sockets, sizeof(gossip->my_contact_info.ci->contact_info->sockets) );
  refresh_contact_info( gossip );
}

fd_gossip_contact_info_t const *
fd_gossip_my_contact_info( fd_gossip_t const * gossip ) {
  return gossip->my_contact_info.ci->contact_info;
}
