%macro rm(dataset);
	/* Remove a dataset. 
	This is a shortcut for proc delete.
	*/
	proc delete lib=work data=&dataset.;run;
%mend;

%macro raise(s);
	/* Write an error message to the log and stop executing
	submitted SAS code. */
	%put ERROR: &s.;
	* stop executing SAS code;
	%abort cancel;
%mend;

%macro peek(din, n);
	%default_to(n, 10);
	proc print data=&din. (obs=&n.);run;
%mend;
%macro p(din, n);
	%default_to(din, &__with__.)
	%peek(&din., n=&n.);
%mend;

%macro ismissing(param);
  %sysevalf(%superq(param)=,boolean)
%mend ismissing;

%macro default_to(mvar, value);
	%if %ismissing(&&&mvar..) %then %let &mvar. = &value.;
%mend;

%macro freq(data, tables, order);
	%default_to(data, &__with__.)
	%default_to(order, freq);
	proc freq data=&data. order=&order.;
		table &tables.
			/ list missing;
		run;
%mend;

%macro levels(din, key, n=10);
	proc sql;
		create table __tmp as
		select &key.
				, count(*) as N
		from &din.
		group by &key.
		order by n desc
		;
		create table __tmp2 as
		select &key., n
				, n / sum(n) * 100 as pct format=3.0
		from __tmp
		;quit;
	%peek(__tmp2, n=&n.);
	%rm(__tmp);
	%rm(__tmp2);
%mend;

%macro missing(din, var);
	title "Missing Values of &din. -> &var.";
	proc sql;
		create table _tot as
		select count(*) as Total
		from &din.
		;
		create table _notmissing as
		select count(*) as Not_Missing
		from &din.
		where not missing(&var.)
		;
		select a.Total format=bignum.
			, b.Not_Missing format=bignum.
			, (a.Total - b.Not_Missing) as Missing format=bignum.
		from _tot as a , _notmissing as b
		;quit;
	title;
	%rm(_tot); %rm(_notmissing);
%mend;

data customer;
	input cust_id segment $ aum;
	datalines;
1 Gold 900
2 Silver 400
3 Silver 350
4 Basic 50
5 Basic .
6 Gold 1200
7 Basic 20
;
run;
%freq(customer, segment);
%levels(customer, segment, n=5);
%missing(customer, aum);
%p(customer, 3);
