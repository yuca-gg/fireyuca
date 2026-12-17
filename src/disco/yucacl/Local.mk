ifdef FD_HAS_HOSTED
$(call add-objs,fd_yucacl_batch fd_yucacl_bundle fd_yucacl_client fd_yucacl_ctl fd_yucacl_fanout fd_yucacl_ingress fd_yucacl_order fd_yucacl_report fd_yucacl_results fd_yucacl_tile fd_yucacl_txn,fd_disco)
$(call make-unit-test,test_yucacl_client,test_yucacl_client,fd_disco fd_waltz fd_tls fd_flamenco fd_tango fd_ballet fd_util)
$(call run-unit-test,test_yucacl_client)
$(call make-unit-test,test_yucacl_results,test_yucacl_results,fd_disco fd_waltz fd_tls fd_flamenco fd_tango fd_ballet fd_util)
$(call run-unit-test,test_yucacl_results)
$(call make-unit-test,test_yucacl_fanout,test_yucacl_fanout,fd_disco fd_tango fd_util)
$(call run-unit-test,test_yucacl_fanout)
$(call make-fuzz-test,fuzz_yucacl_client,fuzz_yucacl_client,fd_disco fd_waltz fd_tls fd_flamenco fd_tango fd_ballet fd_util)
$(call make-unit-test,test_yucacl_tile,test_yucacl_tile,fd_disco fd_waltz fd_tls fd_flamenco fd_tango fd_ballet fd_util)
$(call run-unit-test,test_yucacl_tile)
ifdef FD_HAS_THREADS
$(call make-unit-test,test_yucacl_ctl,test_yucacl_ctl,fd_util)
$(call run-unit-test,test_yucacl_ctl)
endif
ifdef FD_HAS_DOUBLE
$(call make-unit-test,test_pack_tile_yucacl,test_pack_tile_yucacl,fd_disco fd_flamenco fd_tango fd_ballet fd_util)
$(call run-unit-test,test_pack_tile_yucacl)
$(call make-unit-test,test_pack_yucacl_stock,test_pack_yucacl_stock,fd_disco fd_flamenco fd_tango fd_ballet fd_util)
$(call run-unit-test,test_pack_yucacl_stock)
# A benchmark, run as a test for its checks
$(call make-unit-test,bench_pack_yucacl,bench_pack_yucacl,fd_disco fd_waltz fd_tls fd_flamenco fd_tango fd_ballet fd_util)
$(call run-unit-test,bench_pack_yucacl)
endif
endif
