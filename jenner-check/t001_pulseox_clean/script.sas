/*Step 2 (adapted): Clean Pulse Oximetry values - supplemental O2 string parsing*/
/*Derived from Step2_Clean_PulseOx.sas by Xiao Qing (Shirley) Wang*/

/*remove any duplicates*/
PROC SORT DATA=NEWPULSEOX20132017 nodupkey;
BY PatientSID sta3n VitalSignTakenDateTime VitalResultNumeric SupplementalO2;
RUN;

PROC MEANS DATA=NEWPULSEOX20132017 MIN MAX MEAN MEDIAN Q1 Q3;
VAR VitalResultNumeric;
RUN;

PROC FREQ DATA=NEWPULSEOX20132017 order=freq;
TABLE VitalType;
RUN;

DATA all_data;
SET NEWPULSEOX20132017;
if SupplementalO2 ='' then LPM=0;
vital_date=datepart(VitalSignTakenDateTime);
format vital_date mmddyy10.;
year=year(vital_date);
RUN;

PROC FREQ DATA=all_data order=freq;
TABLE LPM;
RUN;

/* Split into need_clean (LPM ne 0) vs dont_clean */
DATA need_clean dont_clean;
SET all_data;
if LPM NE 0 then output need_clean;
else output dont_clean;
RUN;

DATA dont_clean_cohort;
retain patienticn PatientSID sta3n VitalTypeSID VitalType
  vitalSignTakenDateTime vital_date year
  VitalResultNumeric SupplementalO2 SpO2 O2_LPM incoherent;
SET dont_clean;
SpO2=VitalResultNumeric;
incoherent=0;
O2_LPM=LPM;
keep patienticn PatientSID sta3n VitalTypeSID VitalType
  vitalSignTakenDateTime vital_date year
  VitalResultNumeric SupplementalO2 SpO2 O2_LPM incoherent;
RUN;

PROC MEANS DATA=dont_clean_cohort MIN MAX MEAN MEDIAN Q1 Q3;
VAR VitalResultNumeric;
RUN;

/*clean the SupplementalO2: uppercase + compress blanks*/
DATA PulseOx20132017_v1;
SET need_clean;
obs=_N_;
drop LPM;
RUN;

DATA PulseOx20132017_v2 (rename=SupplementalO2_v3=SupplementalO2);
SET PulseOx20132017_v1;
SupplementalO2_v2=upcase(SupplementalO2);
SupplementalO2_v3=compress(SupplementalO2_v2);
drop SupplementalO2_v2 SupplementalO2;
RUN;

/*Select records that don't contain L/MIN*/
PROC SQL;
CREATE TABLE pulse_noLmin AS
SELECT *
FROM PulseOx20132017_v2
WHERE SupplementalO2 not like '%L/MIN%';
QUIT;

PROC FREQ DATA=pulse_noLmin order=freq;
TABLE SupplementalO2;
RUN;

/*Remove % sign and convert to numeric*/
DATA pulse_noLmin2;
SET pulse_noLmin;
supple_char=compress(SupplementalO2,'%');
supple_num=input(supple_char, 3.);
RUN;

PROC MEANS DATA=pulse_noLmin2 MIN MAX MEAN MEDIAN Q1 Q3;
VAR supple_num;
RUN;

/*Jack's conversion: SpO2 and O2_LPM from % supplemental*/
DATA cohort1_20132017_test;
SET pulse_noLmin2;
SpO2=VitalResultNumeric;
O2_LPM=((supple_num/100)-0.21)/0.03;
if O2_LPM < 0 then delete;
RUN;

PROC MEANS DATA=cohort1_20132017_test MIN MAX MEAN MEDIAN Q1 Q3;
VAR VitalResultNumeric SpO2 O2_LPM;
RUN;

/*Coherent vs incoherent split*/
DATA cohort1A_20132017 cohort1B_20132017;
SET cohort1_20132017_test;
if supple_num= VitalResultNumeric then incoherent=1;
  else incoherent=0;
if incoherent=0 then output cohort1A_20132017;
if incoherent=1 then output cohort1B_20132017;
keep patienticn PatientSID sta3n VitalTypeSID VitalType obs
  vitalSignTakenDateTime vital_date year
  VitalResultNumeric SupplementalO2 SpO2 O2_LPM incoherent;
RUN;

/*L/MIN records*/
PROC SQL;
CREATE TABLE pulse_lmin AS
SELECT A.* FROM PulseOx20132017_v2 AS A
WHERE A.obs not IN (SELECT obs FROM pulse_noLmin);
QUIT;

PROC FREQ DATA=pulse_lmin order=freq;
TABLE SupplementalO2;
RUN;

/*Fix typos in L/MIN values*/
DATA pulse_lmin_only2;
SET pulse_lmin;
if SupplementalO2='3EL/MIN' then SupplementalO2='3L/MIN';
if SupplementalO2='5LTL/MIN' then SupplementalO2='5L/MIN';
if SupplementalO2='4LPML/MIN' then SupplementalO2='4L/MIN';
if SupplementalO2='RAL/MIN' then SupplementalO2='0L/MIN';
SupplementalO2_char=compress(SupplementalO2,'L/MIN');
SupplementalO2_num=input(SupplementalO2_char, 3.);
RUN;

PROC MEANS DATA=pulse_lmin_only2 MIN MAX MEAN MEDIAN Q1 Q3;
VAR SupplementalO2_num VitalResultNumeric;
RUN;

/*Cohort 2: L/MIN conversion*/
DATA cohort2_20132017;
retain patienticn PatientSID sta3n VitalTypeSID VitalType obs
  vitalSignTakenDateTime vital_date year
  VitalResultNumeric SupplementalO2 SpO2 O2_LPM incoherent;
SET pulse_lmin_only2;
SpO2=VitalResultNumeric;
incoherent=0;
O2_LPM=SupplementalO2_num;
if SupplementalO2='0L/MIN' then O2_LPM=0;
if O2_LPM=. then delete;
drop SupplementalO2_char SupplementalO2_num;
RUN;

/*Combine all clean cohorts*/
DATA PulseOx_final;
SET dont_clean_cohort cohort1A_20132017 cohort2_20132017;
RUN;

PROC MEANS DATA=PulseOx_final MIN MAX MEAN MEDIAN Q1 Q3;
VAR VitalResultNumeric SpO2 O2_LPM;
RUN;

PROC FREQ DATA=PulseOx_final order=freq;
TABLE year;
RUN;
