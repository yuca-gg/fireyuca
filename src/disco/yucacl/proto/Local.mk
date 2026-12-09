$(call add-objs,yuca_api.pb yuca_types.pb,fd_disco)
$(call make-unit-test,test_yucacl_proto,test_yucacl_proto,fd_disco fd_ballet fd_util)
$(call run-unit-test,test_yucacl_proto)
