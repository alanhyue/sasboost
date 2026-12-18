/* cap input rows for the captured run */
options obs=100;
/* site format used by the library's merge statistics */
proc format;
	picture bignum low-high='000,000,000,009';
run;
