# Data check: SAP_REPLICATED_DATA.zip vs Group 1 SD BRD

Checked 19 Dec 2026. The 12 available BRD tables are in `data/brd_tables/`; other unpacked files are in `data/not_in_brd/`. `dd03l.csv` was not unpacked.

## Missing
KNVV and MVKE are not among the 78 files in the zip (checked by name and by column).

| Missing field | Elsewhere in clients 050/100 |
|---|---|
| KDGRP customer group | LIKP, VBRK: about 90% filled, always `02` |
| VWERK delivering plant | No default; transaction plant WERKS is on VBAP, LIPS, VBRP |
| MVGR1 material group 1 | VBAP, LIPS, VBRP: always blank |
| Sales area | VBAK: always filled |

## Passed
- All 12 tables have every field the BRD names.
- Clients 050 and 100: no orphan items, and every order has a customer and a material.
- Clients 050 and 100: every CAD, EUR and JPY document has a type M rate to USD; ratios are 1:1.
- Client 100: order header value equals the sum of its items; every ordered material has English text and a material group.

## Client 100, rows
| Table | Raw | After cleansing |
|---|---|---|
| VBAK | 7,554 | 7,554 |
| VBAP | 15,352 | 7,684 |
| LIKP | 5,922 | 5,922 |
| LIPS | 6,018 | 6,018 |
| VBRK | 12,849 | 6,430 |
| VBRP | 6,538 | 6,538 |
| VBFA | 40,738 | 40,738 |
| KNA1 | 69 | 69 |
| MARA | 89 | 89 |
| MAKT | 89 | 89 |
| TCURR | 23,790 | 11,901 |
| TCURF | 1,368 | 685 |

Orders run from 4 Jan to 25 Apr 2022.

## Issues to raise with the BA
1. KNVV and MVKE are missing (BR-05, BR-06).
2. Clients 050, 100, 200, 250 and 800 hold data; the BRD names none. 050 and 100 are near copies. Proposed 100: 050 has only 3 material texts. Trade-off: 100 has one version per customer, so SCD2 has no history to show; 050 has up to 7.
3. JPY amounts look 100 times too small: material C0000001 averages 6.05 JPY against 607.96 CAD per unit.
4. Billing amounts are positive for all types. Client 100: 5,410 invoices (302 cancelled), 303 invoice cancellations, 318 credit memos (53 cancelled), 53 credit memo cancellations, 244 debit memos, 102 intercompany.
5. VBAK mixes types. Client 100: 6,765 orders, 95 returns, 192 free of charge, 258 credit and 244 debit memo requests.
6. 1,479 of 5,475 delivered order lines in client 100 (27%) have goods issue one day before order creation.
7. LIPS.NETWR is blank on 1,243 of 6,018 lines (21%) in client 100, so delivered value needs a definition.
8. On-time delivery is undefined. With WADAT_IST <= LFDAT, 5,535 of 5,601 issued deliveries (98.8%) are on time in client 100.

## Notes for the build
- Client 100: 177 rejected order lines (ABGRU), 525 with zero or blank quantity, 298 deliveries with no goods issue date.
- 6 of 5,168 invoice lines are billed before goods issue.
- One delivery line can have up to 28 billing lines.
- Type M rates to USD for CAD, EUR and JPY are dated 2022-01-01, with older 2001 rates for CAD and JPY that are negative (indirect). One rate therefore covers all 2022 documents.
- Client 800 has no rates for KRW and INR; client 200 has customer, material and header gaps.
- No exact duplicates, except 202 in MAKT (none of them in client 100).
