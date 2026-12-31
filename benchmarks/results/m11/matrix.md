| Tryb | Ruch | Bazowy | Wolny odbiornik | Powtórki | Przerwa | ACK µs | Odczyt µs |
|---|---|---:|---:|---:|---:|---|---|
| off | live | 65704 | 72859 | 54552 | 192 | 687 / 1886 / 2057 | 1249 / 2576 / 2698 |
| off | history | 2416 | 2530 | 2518 | 95 | — | — |
| off | both | 4896 | 5057 | 4784 | 361 | 926 / 2003 / 2103 | 1475 / 2780 / 2824 |
| 1m+1h+4h | live | 27648 | 27608 | 28542 | 192 | 2147 / 8020 / 8236 | 2618 / 8680 / 9098 |
| 1m+1h+4h | history | 361 | 364 | 375 | 65 | — | — |
| 1m+1h+4h | both | 1255 | 1247 | 1233 | 364 | 2198 / 6162 / 6323 | 2825 / 12081 / 12825 |

| Tryb | Proces | CPU s | Szczyt RSS B |
|---|---|---:|---:|
| off | MDSE | 5.565 | 50741248 |
| off | live | 0.270 | 10797056 |
| off | sync | 1.655 | 10469376 |
| 1m+1h+4h | MDSE | 14.441 | 56655872 |
| 1m+1h+4h | live | 0.431 | 10649600 |
| 1m+1h+4h | sync | 1.866 | 10518528 |

- off – 46102 nowych transakcji, 6100 duplikatów, 54 ponowień live, 46102 zdarzeń, szczyt kolejki 256, pamięć zarządzana 329696812 B, katalog 3820373 B, restart 0.492 s.
- 1m+1h+4h – 46102 nowych transakcji, 6100 duplikatów, 54 ponowień live, 184418 zdarzeń, szczyt kolejki 3612, pamięć zarządzana 329328684 B, katalog 4196148 B, restart 1.968 s.
