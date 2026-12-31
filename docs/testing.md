# Testing SplinterDB

In this section we discuss how to exercise unit, functional
and performance benchmarking tests.

_Audience: All users and contributors._


## Testing Overview
To run the full test-suite, do: `$ make run-tests` or `$make test-results`.  The former runs the tests and outputs the results to the terminal.  The `test-results` target generates a file with the test results.

The [`make run-tests`](../Makefile#:~:text=run%2Dtests) target invokes the
underlying [`test.sh`](../test.sh) script to run quick tests.

To execute a smaller set of tests, you can do the following:
```shell
$ TESTS_FUNCTION=<func> make <test-results | run-tests>
```
See `test.sh` for valid values for `TESTS_FUNCTION`. It can also name several
functions, separated by spaces.

In CI, all test execution is driven by the top-level [test.sh](../test.sh)
script, which exercises individual build artifacts produced for testing, as
described below. Each CI job runs some of its functions.
[run-tests.yml](../.github/workflows/run-tests.yml) lists them for each build.

### Testing Artifacts

As part of the make build output the following artifacts are produced under
the `./bin` directory:
- A `unit_test` binary, which runs a collection of quick-running unit tests
- A collection of stand-alone unit-test binaries in the `./bin/unit` directory.
- A `driver_test` binary to drive functional and performance tests

-----
The following sections describe how to execute individual testing artifacts,
for more granular test stabilization.

## Running Unit tests

To run all the unit-tests, do:  `$ ./bin/unit_test`

Some unit-tests are designed to run with multiple threads, and larger
volumes of data. These are generally named as stress tests.

You can run them standalone as follows: `$ ./bin/unit/btree_stress_test`

See [Unit testing](./unit-testing.md)
for more details on unit test development and unit testing.


## Running Functional Tests

All functional tests are executed by the `driver_test` binary

```shell
$ ./bin/driver_test --help
Dispatch test --help
invalid test
List of tests:
	btree_test
	filter_test
	splinter_test
	log_test
	cache_test
	ycsb_test
```

Each functional test can be run with different parameters.
Use the following syntax to get the test-specific configuration supported.

` $ ./bin/driver_test <test-name> --help`

```shell
$ ./bin/driver_test btree_test --help
$ ./bin/driver_test splinter_test --help
```

In the `test.sh` script you can find
[examples of the command-line parameters](../test.sh#:~:text=driver%5Ftest%20splinter%5Ftest%20%2D%2Dfunctionality%201000000)
that are commonly used for testing stability.

## Running Performance Tests

SplinterDB performance tests are executed by `driver_test` using the `splinter_test`
option with the `--perf` argument.

Several different options are supported to execute different performance tests.
These can be found using:

 ```$ ./bin/driver_test splinter_test --help```

 An example usage of performance tests that are executed in our CI runs can be found
 [here in test.sh](../test.sh#:~:text=%2D%2Dperf%20%2D%2Dmax%2Dasync%2Dinflight)

## Failing Memory Allocations

In a build with fault injection, tests can make chosen memory allocations fail,
to check that the library copes. Only allocations of the library itself fail,
not those of the tests.

```shell
$ make BUILD_MEMORY_FAULT_INJECTION=1 BUILD_ASAN=1
```

`unit/allocation_failure_test` updates, reads and reopens a small database again
and again, and each time makes another allocation fail. After a failure, the
library must not crash, leak memory or lose data, and must report every
operation which failed. One failed allocation may make only one operation fail.
If run 1234 breaks one of these rules, repeat it with

```shell
$ ./bin/unit/allocation_failure_test --fault-alloc-range 1234 1 <test>
```

Other tests take the same options. See the `--fault-alloc-*` options in the
output of `--help`. But most of these tests do not expect any operation to fail.
So check whether the library reported an error, or mishandled one.

CI does this in the `gcc-asan` builds, where the `fault_tests` group of `test.sh`
needs it.

## Finding Data Races

[ThreadSanitizer](https://clang.llvm.org/docs/ThreadSanitizer.html) reports
data races: two threads use the same memory, at least one of them writes to it,
and neither a lock nor an atomic operation puts one before the other. It can find
a race even if nothing goes wrong, but only in code which several threads run
during the test.

```shell
$ make BUILD_TSAN=1 CC=clang
```

This builds the library and all tests into `build/release-tsan`. A test which
finds a race prints it, and fails with exit status 66 at the end. The tests are
about 10 times slower, so CI runs the smaller `tsan_*` groups of `test.sh`:

```shell
$ BUILD_TSAN=1 CC=clang TESTS_FUNCTION=tsan_unit_tests make run-tests
```

If threads are meant to share the data without a lock, read and write it with
`__atomic_load_n()`, `__atomic_store_n()` and the like. `volatile` is not enough.

ThreadSanitizer does not know about

- I/O which the kernel does. `laio.c` tells it when the kernel uses which
  buffers. So it also reports a thread which changes a page while the kernel
  writes that page to disk, or uses a page which the kernel is still reading.
- memory fences such as `__sync_synchronize()`. It can then report a race which
  is not there. Use an acquire load and a release store instead.
- other processes. Tests in which several of them share memory can report races
  which are not there, too.

It does not report mistakes in the order of atomic operations, or in the order
in which threads take page locks.
