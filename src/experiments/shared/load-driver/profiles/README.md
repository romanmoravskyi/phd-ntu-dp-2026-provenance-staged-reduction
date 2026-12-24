# Load profile

`lcl-diurnal.csv` holds the daily power curves of the load generator. **The curves are synthetic**: they only
give a plausible shape of a day. The prefix `lcl` in the file name is just a name. No Low Carbon London data were used,
neither here nor in the article.

| recordType | profile | dayType | halfHour | value |
|---|---|---|---|---|
| `curve` | profile number | `weekday` or `weekend` | half hour of the day, 0 to 47 | energy of this half hour, kWh |
| `scale` | not used | not used | not used | factor that makes meters differ |

The power of a meter in watts is `value * 2000 * scale`. The generator adds a small random variation that depends only on
the seed, the meter and the time step.

Lines that start with `#` are comments. Another profile with the same columns can be given with `--profile <path>`.
