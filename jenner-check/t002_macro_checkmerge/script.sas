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

%macro nobs(dsn, tovar);
	/* Get the number of observations in a dataset. 
	https://communities.sas.com/t5/SAS-Communities-Library/Determining-the-number-of-observations-in-a-SAS-data-set/ta-p/475174
	*/
	%local __nobs __dsnid;
	%let __nobs=.;
	
	%* Open the data set of interest;
	%let __dsnid = %sysfunc(open(&dsn));
	
	%* If the open was successful get the;
	%* number of observations and CLOSE &dsn;
	%if &__dsnid %then %do;
		%let __nobs=%sysfunc(attrn(&__dsnid,nlobs));
		%let rc  =%sysfunc(close(&__dsnid));
	%end;
	%else %do;
		%raise(Unable to open &dsn - %sysfunc(sysmsg()));
	%end;
	
	%let &tovar. = &__nobs.;
%mend nobs;
* =================================;

%macro ismissing(param);
  %sysevalf(%superq(param)=,boolean)
%mend ismissing;

%macro default_to(mvar, value);
	%if %ismissing(&&&mvar..) %then %let &mvar. = &value.;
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

%macro merge(master, joiner, key, out, title=1, cond=(ina or inb));
	/* Merge data sets; Report Merge statistics.

	cond=(ina or inb ) => full  join
	cond=(ina        ) => left  join
	cond=(inb        ) => right join
	cond=(ina and inb) => inner join
	*/
	%put invoking mymerge function...;
	%put master table ---> &master;
	%put joiner table ---> &joiner;
	%put output table ---> &out;
	data &out.;
		merge &master. (in=ina)
			&joiner. (in=inb)
			;
		by &key;
		if &cond.;
		_ina=.;
		_inb=.;
		_inboth=.;
		if ina then _ina=1;
		if inb then _inb=1;
		if ina and inb then _inboth=1;
	run;

	%if &title.=1 %then %do;
		title "Merge";
		title2 "&cond.";
		title3 "&master. + &joiner. (&key.) -> &out.";
	%end;
	
	proc sql;
		select (select count(*) from &master.) as obs_in_master format bignum.,
			(select count(*) from &joiner.) as obs_in_joiner format bignum.,
			sum(_ina) as left_matched format bignum.,
			count(_inboth) as both_matched format bignum.,
			sum(_inb) as right_matched format bignum.,
			count(*) as obs_in_result format bignum.,
			count(_inboth) / calculated obs_in_master as pct_master_matched format percent10.1,
			count(_inboth) / calculated obs_in_joiner as pct_joiner_matched format percent10.1
		from &out.
		;quit;
	%if &title.=1 %then %do;
		title;
		title2;
		title3;
	%end;
%mend;

%macro dups(din, keys, title=1);
	/* Print statistics of duplicates on *keys*. Multiple keys are separated by comma.*/
	%if &title.=1 %then %do;
		title3 "Dups on &din (&keys)";
	%end;
	proc sql;
		create table _dupcount as
		select &keys., count(*)-1 as N
		from &din
		group by &keys.
		;
		select 	sum(N) + count(*) as num_obs format bignum.,
			count(*) as num_levels format bignum.,
			(select count(*) from _dupcount where N=0) / calculated num_levels as pct_unique_level format percent10.1,
			sum(N) as total_dups format bignum.,
			calculated total_dups / calculated num_obs as pct_dup format percent10.1,
			calculated total_dups / (calculated num_levels * (1-calculated pct_unique_level)) as avg_dup_cnt
		from _dupcount
		;quit;

	%if &title.=1 %then %do;
	title3;
	%end;
%mend;

%macro checkmerge(master, joiner, key, out, cond=(ina or inb), sort=0);
	/* Report duplicated keys in both `master` and `joiner` data; Merge the data; 
	and Report Merged Statistics. */
	%local key keycomma;
	%let keycomma = %prxchange(%nrstr(s/\s+/, /), -1, &key.);

	%if &sort. = 1 %then %do;
		proc sort data=&master.; by &key.;run;
		proc sort data=&joiner.; by &key.;run;
	%end;
	
	title "CheckMerge";
	title2 "type: &cond.";
	title3 "&master. + &joiner. (&key.) -> &out.";
	title4 "Dups on &master.";
	%dups(&master., %bquote(&keycomma.), title=0);
	title;
	title2;
	title3;
	title4 "Dups on &joiner.";
	
	%dups(&joiner., %bquote(&keycomma.), title=0);
	title4 "Merged to &out.";
	%merge(&master., &joiner., &key, &out, title=0, cond=&cond.);
	title4;
%mend;

data customer;
	input cust_id segment $;
	datalines;
1 Gold
2 Silver
3 Silver
4 Basic
5 Basic
6 Gold
;
run;
data revenue;
	input cust_id revenue;
	datalines;
2 120
3 80
3 15
5 40
7 300
;
run;
%checkmerge(customer, revenue, cust_id, merged, cond=(ina), sort=1);
proc print data=merged; run;
%dups(revenue, cust_id);
