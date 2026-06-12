/*Step 3 (adapted): Pulse Oximetry Analysis 2013-2017 - predictive validity*/
/*Derived from Step3_PulseOx_ANALYSIS_2013_2017.sas by Xiao Qing (Shirley) Wang*/

/*Descriptive: pulse oximetry and supplemental oxygen observations*/
PROC FREQ DATA=VAPD_20132017_v3c order=freq;
TABLE pulseox_obs_ind O2_LPM_obs_ind;
RUN;

/*Count pulse oximetry readings by hospitalization*/
PROC SQL;
CREATE TABLE VAPD_20132017_v3d AS
SELECT *, sum(pulseox_obs_ind) as sum_PulseOX_count_hosp,
         sum(O2_LPM_obs_ind) as sum_O2_LPM_count_hosp
FROM VAPD_20132017_v3c
GROUP BY unique_hosp_count_id;
QUIT;

/*Count daily readings*/
PROC SQL;
CREATE TABLE VAPD_20132017_v3e AS
SELECT *, sum(pulseox_obs_ind) as sum_PulseOX_count_daily,
         sum(O2_LPM_obs_ind) as sum_O2_LPM_count_daily
FROM VAPD_20132017_v3d
GROUP BY unique_hosp_count_id, datevalue
ORDER BY unique_hosp_count_id, datevalue;
QUIT;

/*Get unique hosp-level aggregates*/
PROC SORT DATA=VAPD_20132017_v3e nodupkey
  OUT=tab1_hosp (keep=admityear unique_hosp_count_id
                      sum_PulseOX_count_hosp sum_O2_LPM_count_hosp);
BY unique_hosp_count_id;
RUN;

PROC SORT DATA=tab1_hosp;
BY admityear;
RUN;

DATA tab1_hosp;
SET tab1_hosp;
if sum_PulseOX_count_hosp=0 then delete;
RUN;

PROC MEANS DATA=tab1_hosp MIN MAX MEAN MEDIAN Q1 Q3;
VAR sum_PulseOX_count_hosp;
RUN;

PROC MEANS DATA=tab1_hosp MIN MAX MEAN MEDIAN Q1 Q3;
BY admityear;
VAR sum_PulseOX_count_hosp;
RUN;

/*Predictive Validity: day-1 O2 and in-hospital mortality*/
DATA day1_only;
SET VAPD_20132017_v3c;
if datevalue=new_admitdate3;
if O2_LPM=. then O2_LPM=0;
RUN;

PROC SORT DATA=day1_only;
BY patienticn datevalue descending O2_LPM;
RUN;

PROC SORT DATA=day1_only nodupkey OUT=day1_only_v2;
BY patienticn datevalue;
RUN;

PROC FREQ DATA=day1_only_v2 order=freq;
TABLE O2_LPM inhosp_mort;
RUN;

/*Unadjusted logistic: O2 level predicting in-hospital mortality*/
PROC LOGISTIC DATA=day1_only_v2;
MODEL inhosp_mort (event='1')= O2_LPM / RSQ EXPB CL;
RUN;

/*Supplemental oxygen histogram*/
DATA hist_oxygen;
SET VAPD_20132017_v3c;
if O2_LPM_obs_ind=1;
RUN;

PROC FREQ DATA=hist_oxygen order=freq;
TABLE O2_LPM;
RUN;

PROC MEANS DATA=hist_oxygen MIN MAX MEAN MEDIAN Q1 Q3;
VAR O2_LPM SpO2;
RUN;

/*Distribution of pulse oximetry readings*/
DATA pulseox_only;
SET VAPD_20132017_v3c;
if pulseox_obs_ind=1;
if SpO2 >=88 then count=1; else count=0;
RUN;

PROC FREQ DATA=pulseox_only order=freq;
TABLE count;
RUN;
