# Findings

Boston (MBTA), 57 service dates: 27 October to 22 December 2026, 21.4 million observed stop arrivals. Tables and charts: `evaluation/results/findings/boston/`, made by `evaluation/analyse_findings.py`. On time = from 1 minute early to 5 minutes late. An arrival is the last prediction in the live feed, not a measured time.

## 1. Completeness

- **Collection:** 329,373 files were checked, and every full day is complete, with no gap over 90 seconds. Only 26 October is partial (18%), because collection started that evening.
- **Matching with the timetable:** 91.8% of the stops in the feed got a delay (`match_status.png`). The rest: added trips without a timetable time 3.8%, cancelled 1.9%, no observed arrival 1.6%, skipped 0.7%, other 0.1%. A trip cancelled as a whole counts once, so cancelled stops are undercounted.
- **Matching differs by mode:** rail 98%, ferry 98%, bus 96%, subway 72%, light rail 54%. On the Green Line (B, C, D) almost half of the stops belong to added trips. Its results describe only the part of the service that follows the timetable.
- **Quality checks:** 402 of 405 daily checks passed. Two of the failures are 26 October. The third is Thanksgiving (26 November): 1.7% of trips were not in the timetable (limit 1%), nearly all commuter rail trips with weekend trip numbers that the timetable version for that date does not contain.
- **Bad records:** 0.04% of vehicle moves were impossibly fast, 0.005% of positions were outside the area, and 302 arrivals (0.0014%) had an implausible time.

## 2. Punctuality by mode (`modes.png`)

| Mode | On time | Early | Late | Median delay | 95% of arrivals below |
| --- | --- | --- | --- | --- | --- |
| Commuter rail | 74.3% | 10.0% | 15.7% | +1.1 min | 11.1 min |
| Subway | 65.7% | 3.6% | 30.7% | +2.1 min | 19.8 min |
| Ferry | 61.9% | 35.8% | 2.3% | +0.7 min | 3.8 min |
| Bus | 57.5% | 15.2% | 27.3% | +2.2 min | 14.1 min |
| Light rail | 46.8% | 34.5% | 18.6% | +0.5 min | 11.1 min |

- **Early is not always bad.** Ferries arrive early but leave early in only 0.3% of cases. Light rail does leave early in 26% of cases.
- **Light rail (Green Line and Mattapan Line) runs ahead of its timetable.** The share of early arrivals grows along the trip, from 27% at the first stops to 42% at the last, and is high all day (27-40% between 05:00 and 23:00). The planned running times look too generous for the trips that can be compared. The cause is an interpretation, not something the data proves.

## 3. When (`hours.png`, `weekday_weekend.png`, `on_time_per_day.png`)

- **Worst hour:** 17:00-17:59 on weekdays, 45.6% on time and 5.2 minutes late on average. The morning low is 08:00-08:59 (55.4%). Weekends have no morning low; their worst hours are 14:00-15:59 (about 52.5%).
- **Weekday against weekend:** 57.1% and 59.5% on time, a small difference. Bus and ferry are better at weekends, light rail is worse.
- **Quiet days are early, not on time.** On Thanksgiving and the day after, about a third of arrivals were early and the mean delay fell from about 200 to under 30 seconds. A likely reason is less road traffic, but traffic was not measured.

## 4. Which routes

- **Late or left early most often** (`worst_routes.png`): bus 37 (59%), 29 (57%), 112 (55%), 350 (54%), then the Red Line (53%).
- **Red Line:** 52% of arrivals more than 5 minutes late, 7.3 minutes on average, and already late at the first stops. Only 61% of its stops could be compared with the timetable.
- **Infrequent routes that cost the most time in the weekday peaks** (`most_lost_minutes.png`): bus 240, 70, 34E, 354 and 455, about 17,000-20,000 minutes per weekday, summed over arrivals.
- **Frequent routes with the most extra waiting in the peaks** (`excess_wait.png`): bus 1 (2.3 minutes), 32, 77, 66 and 39 (2.1-2.2).
- **The two views differ:** of the five infrequent routes that cost the most time, none is among the ten that are late or leave early most often.
- **Blue Line, 12-22 December:** only 10 of its 24 stops appear from 12 to 20 December, and most trips on 21 and 22 December are marked cancelled. This inflates its excess wait (2.3 minutes on average, but 0.8 on a typical weekday), so its place in the ranking should not be used. The feed does not say why.

## 5. Rain (`weather.png`)

- **Commuter rail is about a minute later in rain** (+64 to +66 s; standard error 23 s over 21 dates) and about 3 percentage points less often on time. Both ways of comparing agree.
- **Bus:** no reliable effect. The extra delay is 8-9 s with all dates and 25 s without the two Thanksgiving days, so it depends on which days are included.
- **Subway and light rail:** 32-38 s later on average, but the days differ so much that this is not a reliable effect.
- **Snow:** only 6 hours, too few to say anything.

## 6. Limits

- One city and 8 weeks of autumn and early winter.
- Arrivals are the feed's last predictions. Accuracy against vehicle positions was checked in Session 9 (decisions.md, 2026-12-12).
- No passenger counts: lost minutes are per arrival, not per person.
- Weather is one point for the whole city. Rain, traffic and holidays are links, not proven causes.
- Light rail and subway results cover only 54% and 72% of their stops.
