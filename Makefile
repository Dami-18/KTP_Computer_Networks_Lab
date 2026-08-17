.PHONY: all lib init users clean
all: lib init users

lib:
	$(MAKE) -f Makefile.libgen all

init:
	$(MAKE) -f Makefile.init all

users:
	$(MAKE) -f Makefile.users all

clean:
	$(MAKE) -f Makefile.users clean
	$(MAKE) -f Makefile.init clean
	$(MAKE) -f Makefile.lib clean