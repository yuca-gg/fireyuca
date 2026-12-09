ifdef FD_HAS_HOSTED
$(call add-objs,fd_dedup_tile,fd_disco)
# $(call make-unit-test,test_dedup,test_dedup,fd_disco fd_tango fd_util)
$(call make-unit-test,test_dedup_tile_yucacl,test_dedup_tile_yucacl,fd_disco fd_flamenco fd_ballet fd_tango fd_util)
$(call run-unit-test,test_dedup_tile_yucacl)
endif
