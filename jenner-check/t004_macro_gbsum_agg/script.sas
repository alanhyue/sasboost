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

%macro ismissing(param);
  %sysevalf(%superq(param)=,boolean)
%mend ismissing;

%macro default_to(mvar, value);
	%if %ismissing(&&&mvar..) %then %let &mvar. = &value.;
%mend;

%macro sort(data, by, nodupkey, out);
	%local data_stmt dup_stmt out_stmt;
	%default_to(nodupkey, 1);
	%let data_stmt=;
	%if %ismissing(&data.) %then %do;
		%let data_stmt=;
	%end;%else %do;
		%let data_stmt=%str(data=&data.);
	%end;
	%let dup_stmt = nodupkey ;
	%if &nodupkey. = 0 %then %do;
		%let dup_stmt =;
	%end;
	%let out_stmt = %str(out=&out.) ;
	%if %ismissing(&out.) %then %do;
		%let out_stmt = ;
	%end;
	proc sort &data_stmt. &dup_stmt. &out_stmt.; by &by.;
%mend;

%macro gbsum(din, by, value, dout);
    %local bycomma;
    %let bycomma = %prxchange(%nrstr(s/\s+/, /), -1, &by.);
    proc sql;
        create table &dout. as
        select	&bycomma.
            , sum(&value.) as &value.
        from	&din.
        group by &bycomma.
        ;quit;
%mend;

%macro agg(din, index, by, value, dout);
    %local bycomma;
    %gbsum(&din., &index. &by., &value., __tmp_);
    %let bycomma = %prxchange(%nrstr(s/\s+/, /), -1, &by.);
    data __tmp_;
        set __tmp_;
        cat = catx('_', &bycomma.);
        run;
    %sort(__tmp_, &index., nodupkey=0);
    %unstack(__tmp_, &index., cat, &value., dout=&dout.);
    %rm(__tmp_);
%mend;


%macro prxchange(pat, n, str);
	/* Apply the regex on the string and return the result.
	Example
	=======
	%put %prxchange(s/a/xxx/, -1, halo); --> hxxxlo

	Parameters
	==========
	pat : perl-regular-expression.
		No quotation mark.
	n : int.
		Number of occurances to replace. -1 to replace all occurances.
	str : string.
		String to apply regex. No quotation mark.
	
	Returns
	=======
	Result string.
	*/
	%sysfunc(PRXCHANGE(&pat., &n., &str.))
%mend;

%macro unstack(din, index, col, value, dout);
	proc transpose data=&din. out=&dout.(drop=_NAME_) prefix=&value._;
		id &col.;
		by &index.;
		var &value.;
		run;
%mend;

data sales;
	input cust_id $ market $ item $ amt;
	datalines;
A hk bond 10
A hk bond 5
A hk fund 7
B sg bond 3
B hk fund 8
B hk fund 2
;
run;
%gbsum(sales, cust_id market, amt, sales_by_market);
proc print data=sales_by_market; run;
%agg(sales, cust_id, market item, amt, wide);
proc print data=wide; run;
