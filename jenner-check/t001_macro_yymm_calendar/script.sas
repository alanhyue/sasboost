%macro raise(s);
	/* Write an error message to the log and stop executing
	submitted SAS code. */
	%put ERROR: &s.;
	* stop executing SAS code;
	%abort cancel;
%mend;

%macro plus(tovar, __n);
    /* Equivalent to &tovar. += &n. */
    %let &tovar.=%eval(&&&tovar..+&__n.);
%mend;

%macro mod(value, __n);
	/* Equivalent to mod(10,3) -> 1 */
	%sysfunc(mod(&value., &__n.))
%mend;

%macro move_yymm(yymm, n, tovar);
	/* Move from `yymm` by `n` months, store results in `tovar`.

	Implemented purely in macro so it can be invoked anywhere in 
	the SAS program.

	Example 
	=======
	%local newyymm;
	%move_yymm(1801,-2, newyymm);
	%put &newyymm.; => 1711
	*/
	%local yymm n i cur mod;
	%let cur = &yymm.;
	%if &n. > 0 %then %do;
		%do i=1 %to &n;
			%let cur = %eval(&cur.+1);
			%let mod = %sysfunc(mod(&cur.,100));
			%if &mod.>12 %then %do;
				%let cur = %eval(&cur. + 88);
			%end;
		%end;
	%end;
	%else %do;
		%let n = %eval(-&n.);
		%do i=1 %to &n;
			%let cur = %eval(&cur.-1);
			%let mod = %sysfunc(mod(&cur.,100));
			%if &mod.=0 %then %do;
				%let cur = %eval(&cur. - 88);
			%end;
		%end;
	%end;
	%let &tovar.=&cur.;
%mend;


%macro loopfunc_yymm(func, start, end);
	/* Example
	%loopfunc_yymm(print, 1710, 1801);
	>>> %print(1710);
		%print(1711);
		%print(1712);
		%print(1801);
	*/
	%local func start end _tempyymm _nextyymm;
	%let _tempyymm = &start.;
	%do %while (&_tempyymm. <= &end.);
		%&func.(&_tempyymm.);
		%move_yymm(&_tempyymm., 1, _nextyymm);
		%let _tempyymm = &_nextyymm.;
	%end;
%mend;

%macro diff_yymm(__start, __end, tovar);
	/*Returns number of months between the start and end, both 
	in yymm format. 
	
	Example
	=======
	%local diff;
	%diff_yymm(1802,1710, diff);
	%put &diff.; => -4
	*/
    %local step n;
    %if &__start. <= &__end. %then %do;
        %let step=1;
    %end;
    %else %do;
        %let step=-1;
    %end;

    %let n=0;
    %do %while (&__start. ne &__end.);
        %let n=%eval(&n.+&step.);
        %move_yymm(&__start., &step., __start);
    %end;
    %let &tovar.=&n.;
%mend;


%macro assertEQ(valueA, valueB, msg);
    %if &valueA. = &valueB. %then %do;
        * pass;
    %end;
    %else %do;
        %raise([AssertionError] &msg.);
    %end;
%mend;


%let a=;
%move_yymm(1510, 3, a);
%put NEWYYMM=&a.;
%move_yymm(1904, -12, a);
%put NEWYYMM=&a.;
%let d=;
%diff_yymm(1411, 1711, d);
%put MONTHS=&d.;
%diff_yymm(1411, 1312, d);
%put MONTHS=&d.;
%put MOD=%mod(517,10);
%let x=7;
%plus(x, 51);
%assertEQ(&x., 58, %nrstr(%plus failed.));
%put X=&x.;
%macro showyymm(yymm); %put MONTH=&yymm.; %mend;
%loopfunc_yymm(showyymm, 1711, 1802);
