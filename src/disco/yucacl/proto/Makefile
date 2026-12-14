# Regenerates the nanopb sources from the .proto and .options files with
# nanopb 0.4.9.1, the version of src/third_party/nanopb (`pip install
# nanopb==0.4.9.1`).  The generated files are checked in; the build does not
# run this.

NANOPB_GEN?=nanopb_generator

PROTOS:=
PROTOS+=yuca_types
PROTOS+=yuca_api

.PHONY: generate
generate: $(addsuffix .pb.h,$(PROTOS)) $(addsuffix .pb.c,$(PROTOS))

%.pb.h %.pb.c: %.proto %.options
	$(NANOPB_GEN) --protoc-opt=--experimental_allow_proto3_optional --options-file $(patsubst %.proto,%.options,$<) $<
	sed -i 's|#include <pb.h>|#include "../../../third_party/nanopb/pb_firedancer.h"|' $(patsubst %.proto,%.pb.h,$<)

.PHONY: clean
clean:
	rm -f $(addsuffix .pb.h,$(PROTOS)) $(addsuffix .pb.c,$(PROTOS))
