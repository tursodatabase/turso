# Makefile for CheckpointSiblings TLA+ Model Checking

TLA2TOOLS ?= tla2tools.jar
JAVA_OPTS ?= -XX:+UseParallelGC -Xmx2g
TLC_OPTS ?= -workers auto -cleanup -noGenerateSpecTE
TLC = java $(JAVA_OPTS) -cp $(TLA2TOOLS) tlc2.TLC $(TLC_OPTS)

SPEC = CheckpointSiblings.tla

# Exit status of TLC when a behavior violates a temporal property.
LIVENESS_VIOLATION = 13

# Configurations in which every property holds.
PASSING = Permanent InOrder AfterAllocation StepOnYield KeepSiblings

all: reproduce check CheckpointSiblings.pdf

# Prints the behavior that freezes the checkpoint. Fails if TLC finds none.
reproduce: $(TLA2TOOLS)
	$(TLC) -config CurrentCode.cfg $(SPEC); test $$? -eq $(LIVENESS_VIOLATION)

check: $(PASSING:%=check-%)

check-%: %.cfg $(TLA2TOOLS)
	$(TLC) -config $< $(SPEC)

CheckpointSiblings.pdf: $(TLA2TOOLS) $(SPEC)
	java -cp $(TLA2TOOLS) tla2tex.TLA -shade -latexCommand pdflatex $(SPEC)
	pdflatex CheckpointSiblings.tex
	rm -f CheckpointSiblings.tex CheckpointSiblings.aux CheckpointSiblings.log

$(TLA2TOOLS):
	curl -LO https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar

clean:
	rm -rf states/ CheckpointSiblings.pdf

.PHONY: all reproduce check clean
