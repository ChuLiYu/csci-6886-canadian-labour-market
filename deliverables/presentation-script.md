# Deliverable 2 - Canadian Labour Market Analysis

## 1. Pay, employment and job vacancies in Canada

Hello. We are Sanisha Shrestha and Liyu Chu. Our project compares pay, employment and job vacancies across British Columbia, Alberta, Quebec and Ontario. We look at four professional occupation groups from 2023 through 2025. We also test how Pandas and two local Spark configurations handle the same workload as the number of input files grows. I’ll start with the data, then show the labour market results, the wage holdout and the processing benchmark.

## 2. How do the four labour markets compare?

Our main question asks how hourly pay, employment and fourth-quarter vacancies vary by province and occupation over three years. The Labour Force Survey supplies monthly microdata. The Job Vacancy and Wage Survey supplies published quarterly vacancy estimates. The simplified group names on the slide map to the four three-digit occupation codes shown. Applied sciences excludes engineering. Our supporting question compares Pandas with Spark using one and four local worker threads, with one, two and three years of files.

## 3. Spark turns monthly records into weighted estimates

Spark reads the CSVs, casts the fields, filters to employed records in scope and groups by year, month, province and occupation. It then counts records and sums survey weights and weighted wage amounts. Each monthly file passed a record ID uniqueness check, and we found no invalid weights among eligible records. Employee pay requires a positive hourly wage and is converted from cents. Employment includes self-employment. Annual employment averages the twelve monthly weighted totals, and annual wages are weighted across employee records. Then we validate a one-to-one join to the vacancy table. This is a sample of the actual Spark output.

## 4. Hourly employee pay

This chart compares weighted mean hourly pay for employees in 2025. Each group of four bars shows the same occupation across the provinces. Engineering in Alberta had the highest estimate, at $62.86 per hour. For engineering alone, provincial means ranged from $54.45 to $62.86 per hour. These are nominal Canadian dollars. The comparison excludes self-employed earnings and does not adjust for inflation, cost of living or differences in the composition of each group.

## 5. Average monthly employment

We now switch from employee pay to the number of employed people. The bars are average monthly estimates, in thousands, including self-employed workers. The largest province and occupation cell was applied sciences in Ontario, with about 450,787 people. Employment measures the size of the existing workforce. Larger provincial populations can produce larger counts, so these figures should be interpreted as market size.

## 6. Q4 vacancies across the four groups

Here we add the four published provincial vacancy estimates for each occupation. Across all four occupations, fourth-quarter vacancies fell from 57,760 in 2023 to 42,665 in 2025. Nursing & allied health had the most vacancies in 2025, with 16,665. We use the same quarter in each year to make this comparison more consistent. Vacancies are an employer-survey snapshot and include jobs at differing skill levels within these occupation groups. They do not directly measure anyone’s chances of getting hired.

## 7. Provincial Q4 vacancies

As a group, nursing and allied health accounted for the most vacancies across the four provinces combined. Ontario’s pattern was different. Its published estimate for applied sciences was 7,015, or 4.4 percent of all Ontario vacancies that quarter. Nursing and allied health had 6,090 estimated vacancies in Ontario. The denominator for a vacancy share is all estimated vacancies in that province and quarter. Employers also report offered hourly wages. We keep those in the results table separately because they describe unfilled jobs, while Labour Force Survey pay describes employees.

## 8. Three-year comparison

This figure indexes all three measures to one hundred in 2023 so we can compare how they changed on one scale. Pooled employee pay moved from $47.32 to $51.72 an hour, and average monthly employment went from 1,849,284 to 1,966,411. Meanwhile, the selected groups represented 10.6 percent of all fourth-quarter vacancies across the four provinces in 2025. The pay index can reflect changes in who is employed. These measures also cover different periods: pay and employment summarize the year, while vacancies refer to the fourth quarter.

## 9. Analytical model and temporal holdout

Our analytical model uses province and occupation as group identifiers and estimates employee hourly pay with a survey-weighted mean. We fit it on the 2023 and 2024 records and compare its estimates with all sixteen 2025 cells. Its mean absolute error is $3.23 per hour, compared with $4.88 for one pooled mean and $2.12 for carrying forward the 2024 group estimates. Its root mean square error is $3.55. The holdout tests how well historical group means carry into the next year. Weighted means are interpretable for these small numbers of groups, so PyTorch would add complexity with little benefit to this question.

## 10. Supporting question and runtime benchmark

We benchmarked the same work over twelve, twenty-four and thirty-six files on one machine. We started a new process for each run, included the read and output, and used the median of three runs. With all thirty-six files, Spark took 17.23 seconds with one thread and 11.58 seconds with four threads. Pandas took 4.60 seconds. The outputs matched for counts and within numerical tolerance for weighted sums. The timing includes Spark startup, and this small single-host experiment cannot tell us where distributed Spark would overtake Pandas.

## 11. Thread tuning on the full workload

We then held the input at thirty-six files and tested Spark with one, two, four, six and eight local threads. With fresh processes, the fastest Spark setting used 6 threads and took 10.93 seconds. Pandas took 4.42 seconds. With reused processes after one warm-up, the best Spark setting used 6 threads and took 2.64 seconds, compared with 4.13 seconds for Pandas. Each run reread the CSVs and produced equivalent output. Spark did not cache a DataFrame, and the operating system file cache was not cleared. The plots use separate scales.

## 12. Conclusion and live demonstration

The project answers the main question with three measures at the province and occupation level. We also answered the processing question for this machine and input range. For the demo, I’ll run the one-year Spark command and open the output CSV. The run should produce 192 monthly group rows. I’ll filter the output to January and Ontario, then point to the sample count, the weighted employment and the components used to compute hourly pay. Our next analytical steps would be to estimate survey uncertainty and compare real purchasing power across provinces.

## 13. Data, code and verification

These are the two Statistics Canada sources used in the project. The reproducibility package includes the download instructions, analytic code and outputs. OpenAI Codex assisted with coding, debugging, result checks and slide drafting. The code checks the join keys and compares Spark and Pandas outputs. The project team should review the code and rehearse the live demo before submission.
