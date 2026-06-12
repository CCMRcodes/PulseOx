options obs=100;
/* Mock hospitalization + pulse oximetry merged dataset
   Replaces VAPD_20132017_v3c (from Step3_PulseOx_ANALYSIS_2013_2017.sas)
   which requires final.vatova20142017, vital.PulseOx_YYYYMMDD (VA CDW libnames) */
DATA VAPD_20132017_v3c;
  format new_admitdate3 date9. new_dischargedate3 date9. datevalue date9.;
  /* hosp 1: 3 patient-days, no O2 */
  patienticn=9001; unique_hosp_count_id=1; admityear=2013;
  new_admitdate3='01JAN2013'd; new_dischargedate3='05JAN2013'd; hosp_los=4;
  icu=0; female=0; age=65; race=1; inhosp_mort=0; mort30_admit=0;
  datevalue='01JAN2013'd; VitalResultNumeric=96; O2_LPM=0; SpO2=96; pulseox_obs_ind=1; O2_LPM_obs_ind=0; OUTPUT;
  datevalue='02JAN2013'd; VitalResultNumeric=94; O2_LPM=0; SpO2=94; pulseox_obs_ind=1; O2_LPM_obs_ind=0; OUTPUT;
  datevalue='03JAN2013'd; VitalResultNumeric=97; O2_LPM=0; SpO2=97; pulseox_obs_ind=1; O2_LPM_obs_ind=0; OUTPUT;
  /* hosp 2: ICU, supplemental O2, in-hospital mortality */
  patienticn=9002; unique_hosp_count_id=2; admityear=2013;
  new_admitdate3='10JAN2013'd; new_dischargedate3='14JAN2013'd; hosp_los=4;
  icu=1; female=1; age=72; race=2; inhosp_mort=1; mort30_admit=1;
  datevalue='10JAN2013'd; VitalResultNumeric=92; O2_LPM=4; SpO2=92; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  datevalue='11JAN2013'd; VitalResultNumeric=90; O2_LPM=6; SpO2=90; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  datevalue='12JAN2013'd; VitalResultNumeric=95; O2_LPM=3; SpO2=95; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  /* hosp 3: 2 days, no O2 */
  patienticn=9003; unique_hosp_count_id=3; admityear=2014;
  new_admitdate3='15FEB2014'd; new_dischargedate3='18FEB2014'd; hosp_los=3;
  icu=0; female=0; age=58; race=1; inhosp_mort=0; mort30_admit=0;
  datevalue='15FEB2014'd; VitalResultNumeric=98; O2_LPM=0; SpO2=98; pulseox_obs_ind=1; O2_LPM_obs_ind=0; OUTPUT;
  datevalue='16FEB2014'd; VitalResultNumeric=97; O2_LPM=0; SpO2=97; pulseox_obs_ind=1; O2_LPM_obs_ind=0; OUTPUT;
  /* hosp 4: ICU, high O2, survived */
  patienticn=9004; unique_hosp_count_id=4; admityear=2014;
  new_admitdate3='20MAR2014'd; new_dischargedate3='27MAR2014'd; hosp_los=7;
  icu=1; female=0; age=80; race=3; inhosp_mort=1; mort30_admit=0;
  datevalue='20MAR2014'd; VitalResultNumeric=88; O2_LPM=8; SpO2=88; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  datevalue='21MAR2014'd; VitalResultNumeric=91; O2_LPM=10; SpO2=91; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  datevalue='22MAR2014'd; VitalResultNumeric=94; O2_LPM=5; SpO2=94; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  /* hosp 5: no O2 */
  patienticn=9005; unique_hosp_count_id=5; admityear=2015;
  new_admitdate3='05APR2015'd; new_dischargedate3='08APR2015'd; hosp_los=3;
  icu=0; female=1; age=61; race=2; inhosp_mort=0; mort30_admit=0;
  datevalue='05APR2015'd; VitalResultNumeric=99; O2_LPM=0; SpO2=99; pulseox_obs_ind=1; O2_LPM_obs_ind=0; OUTPUT;
  datevalue='06APR2015'd; VitalResultNumeric=96; O2_LPM=0; SpO2=96; pulseox_obs_ind=1; O2_LPM_obs_ind=0; OUTPUT;
  /* hosp 6: ICU, high O2, died */
  patienticn=9006; unique_hosp_count_id=6; admityear=2015;
  new_admitdate3='12MAY2015'd; new_dischargedate3='20MAY2015'd; hosp_los=8;
  icu=1; female=0; age=75; race=1; inhosp_mort=1; mort30_admit=1;
  datevalue='12MAY2015'd; VitalResultNumeric=86; O2_LPM=12; SpO2=86; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  datevalue='13MAY2015'd; VitalResultNumeric=89; O2_LPM=8;  SpO2=89; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  /* hosp 7: 2016, no O2 */
  patienticn=9007; unique_hosp_count_id=7; admityear=2016;
  new_admitdate3='01JUN2016'd; new_dischargedate3='04JUN2016'd; hosp_los=3;
  icu=0; female=0; age=55; race=2; inhosp_mort=0; mort30_admit=0;
  datevalue='01JUN2016'd; VitalResultNumeric=97; O2_LPM=0; SpO2=97; pulseox_obs_ind=1; O2_LPM_obs_ind=0; OUTPUT;
  datevalue='02JUN2016'd; VitalResultNumeric=98; O2_LPM=0; SpO2=98; pulseox_obs_ind=1; O2_LPM_obs_ind=0; OUTPUT;
  /* hosp 8: 2016, low O2 */
  patienticn=9008; unique_hosp_count_id=8; admityear=2016;
  new_admitdate3='10JUL2016'd; new_dischargedate3='15JUL2016'd; hosp_los=5;
  icu=0; female=1; age=68; race=3; inhosp_mort=0; mort30_admit=0;
  datevalue='10JUL2016'd; VitalResultNumeric=95; O2_LPM=2; SpO2=95; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  datevalue='11JUL2016'd; VitalResultNumeric=93; O2_LPM=3; SpO2=93; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  /* hosp 9: 2017, ICU, very high O2, died */
  patienticn=9009; unique_hosp_count_id=9; admityear=2017;
  new_admitdate3='15AUG2017'd; new_dischargedate3='22AUG2017'd; hosp_los=7;
  icu=1; female=0; age=77; race=1; inhosp_mort=1; mort30_admit=1;
  datevalue='15AUG2017'd; VitalResultNumeric=84; O2_LPM=15; SpO2=84; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  datevalue='16AUG2017'd; VitalResultNumeric=87; O2_LPM=12; SpO2=87; pulseox_obs_ind=1; O2_LPM_obs_ind=1; OUTPUT;
  /* hosp 10: 2017, no O2 */
  patienticn=9010; unique_hosp_count_id=10; admityear=2017;
  new_admitdate3='20SEP2017'd; new_dischargedate3='23SEP2017'd; hosp_los=3;
  icu=0; female=0; age=62; race=2; inhosp_mort=0; mort30_admit=0;
  datevalue='20SEP2017'd; VitalResultNumeric=96; O2_LPM=0; SpO2=96; pulseox_obs_ind=1; O2_LPM_obs_ind=0; OUTPUT;
RUN;
