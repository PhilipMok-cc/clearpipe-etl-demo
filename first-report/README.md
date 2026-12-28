# From a CSV to a report in three minutes

You need ClearPipe ETL and [orders.csv](orders.csv), 240 invented orders of a small shop. You write no code.

1. **Open ClearPipe ETL.** Your browser opens. Everything stays on your machine.
2. **Press “+” next to Pipelines** on the left. Call it `sales_by_country` and press **Create**.
3. **Drag `orders.csv` onto the empty canvas.** The first rows appear below. ClearPipe has found six columns, and `sales` is an exact decimal, so totals do not drift.
4. **Click “Aggregate”** in the list of steps. Call it `by_country` and press **Add**. It takes its rows from `orders`.
5. **On the right, choose `country`** under *Group by*. Under *Results*, choose **Sum**, then type `sales` and `total_sales`. Press **Save**.
6. **Click “File” under “Write”.** Call it `report` and press **Add**.
7. **Press “Run”,** then **View file**.

You should see:

| country | total_sales |
| --- | --- |
| Hong Kong | 3454.60 |
| Japan | 2280.40 |
| Singapore | 1046.30 |
| Taiwan | 1262.50 |

## Now break it

Open `orders.csv` in a text editor. Change the `sales` of the first order to `sixty`, save it, and drag the file onto the canvas again. Agree to replace the old one.

Press **Run**. It stops and tells you which row is wrong, and `report.csv` still has the last good result. Put `65.80` back, drop the file once more and run again.

## Where to go next

- **History and packages**, on the left, has every version you saved. You can put any of them back.
- **Preview MD** shows the pipeline as the text file that it is. You can edit it there, keep it in git, or let an AI assistant write it.
