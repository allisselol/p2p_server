#!/bin/bash
# Приёмочные сценарии из раздела 7 ТЗ.
# Запуск: ./demo.sh            (из папки проекта, после make)
#
# Каждый пир работает в своей папке внутри demo_run/, журналы всех программ
# остаются там же (*.log) - по ним можно посмотреть ход любого сценария.
# Порты: трекер 9900, пиры 7901 и дальше - чтобы не мешать вашему ./tracker на 9000.

set -u
cd "$(dirname "$0")"
DIR="$PWD"
TRACKER="$DIR/tracker"
PEER="$DIR/peer"
RUN="$DIR/demo_run"
TP=9900                                  # порт трекера

if [ ! -x "$TRACKER" ] || [ ! -x "$PEER" ]; then
    echo "Сначала соберите проект: make"
    exit 1
fi

PIDS=""                                  # все запущенные фоном программы
PASS=0
FAIL=0

# При выходе (и по Ctrl+C) останавливаем всё, что запустили
cleanup() {
    for p in $PIDS; do kill "$p" 2>/dev/null; done
    wait 2>/dev/null
}
trap cleanup EXIT

ok()   { echo "  [OK]   $1"; PASS=$((PASS + 1)); }
fail() { echo "  [FAIL] $1"; FAIL=$((FAIL + 1)); }

# Ждёт, пока на порту появится слушающий сокет (не дольше 5 сек).
# /dev/tcp - встроенная возможность bash подключиться к порту без nc.
wait_port() {
    for _ in $(seq 1 50); do
        (exec 3<>/dev/tcp/127.0.0.1/"$1") 2>/dev/null && return 0
        sleep 0.1
    done
    echo "  порт $1 так и не открылся"
    return 1
}

# seed <папка> <файл> <порт> - запустить раздающего фоном, вернуть его PID в LAST
seed() {
    (cd "$RUN/$1" && exec "$PEER" -t 127.0.0.1:$TP -p "$3" seed "$2" > "$RUN/seed_$1_$3.log" 2>&1) &
    LAST=$!
    PIDS="$PIDS $LAST"
    wait_port "$3"
}

# get <папка> <файл> <порт> - скачать (порт 0 - только скачать). Журнал в get_<папка>.log
get() {
    (cd "$RUN/$1" && exec "$PEER" -t 127.0.0.1:$TP -p "$3" get "$2" > "$RUN/get_$1.log" 2>&1)
}

# Отправляет строку раздающему на порт $1 и возвращает первую строку ответа
ask() {
    exec 3<>/dev/tcp/127.0.0.1/"$1" || return 1
    printf '%s\n' "$2" >&3
    local line
    read -r -t 5 line <&3
    exec 3<&-
    echo "$line"
}

# ---------------------------------------------------------------- подготовка
echo "Подготовка файлов в $RUN ..."
rm -rf "$RUN"
mkdir -p "$RUN"/{s1,s2,s3,s4,s5,s6,s7,s8,s9,s10,s11,c1,c2,c3,c4,c5,c6,c7,c8,c9,c10,c11}
head -c 1000000  /dev/urandom > "$RUN/s1/f.bin"        # 62 куска, последний неполный
cp "$RUN/s1/f.bin" "$RUN/s2/"
: > "$RUN/s1/empty.bin"                                 # 0 байт
head -c 40000    /dev/urandom > "$RUN/s1/odd.bin"       # не кратен 16384
head -c 100000   /dev/urandom > "$RUN/s3/bad.bin"       # его испортим в сценарии 7
head -c 100000   /dev/urandom > "$RUN/s4/p.bin"         # для М1.1 (разные размеры куска)
cp "$RUN/s4/p.bin" "$RUN/s5/"
head -c 30000000 /dev/urandom > "$RUN/s6/slow.bin"      # для М1.2 (прогресс)
head -c 8000000  /dev/urandom > "$RUN/s7/mid.bin"       # для М2.3 (докачка), 489 кусков
head -c 1000000  /dev/urandom > "$RUN/s8/q.bin"         # для М2.1 (испорченный раздающий)
cp "$RUN/s8/q.bin" "$RUN/s9/"
head -c 8000000  /dev/urandom > "$RUN/s10/r.bin"        # для М3.1/М3.2, 489 кусков
cp "$RUN/s10/r.bin" "$RUN/s11/"
# Файл побольше для сценария 4 (3052 куска)
head -c 50000000 /dev/urandom > "$RUN/s1/big.bin"
cp "$RUN/s1/big.bin" "$RUN/s2/"

(cd "$RUN" && exec "$TRACKER" -p $TP > "$RUN/tracker_out.log" 2>&1) &
TRACKER_PID=$!
PIDS="$PIDS $TRACKER_PID"
wait_port $TP || exit 1

# ------------------------------------------------------------------ сценарий 1
echo "Сценарий 1. Один раздающий, один качающий"
seed s1 f.bin 7901; S1=$LAST
if get c1 f.bin 0 && cmp -s "$RUN/s1/f.bin" "$RUN/c1/f.bin"; then
    ok "файл побайтово совпал (cmp)"
else
    fail "файл не скачался или отличается (см. get_c1.log)"
fi

# ------------------------------------------------------------------ сценарий 2
echo "Сценарий 2. Два раздающих"
seed s2 f.bin 7902; S2=$LAST
# Качающий после загрузки сам станет раздающим на 7903 - он нужен в сценарии 3
(cd "$RUN/c2" && exec "$PEER" -t 127.0.0.1:$TP -p 7903 get f.bin > "$RUN/get_c2.log" 2>&1) &
C2=$!
PIDS="$PIDS $C2"
# Порт 7903 (М3.2) открывается в самом начале загрузки, поэтому ждём не его,
# а конца загрузки
for _ in $(seq 1 100); do
    grep -q "Готово" "$RUN/get_c2.log" 2>/dev/null && break
    sleep 0.1
done
n=$(grep -c "получено кусков" "$RUN/get_c2.log")
if [ "$n" -eq 2 ] && cmp -s "$RUN/s1/f.bin" "$RUN/c2/f.bin"; then
    ok "куски пришли от обоих: $(grep -o 'от [0-9.:]* получено кусков: [0-9]*' "$RUN/get_c2.log" | paste -sd ';' | sed 's/;/; /g')"
else
    fail "куски пришли не от обоих раздающих (см. get_c2.log)"
fi

# ------------------------------------------------------------------ сценарий 3
echo "Сценарий 3. Качающий стал раздающим"
kill $S1 $S2; wait $S1 $S2 2>/dev/null
if get c3 f.bin 0 && cmp -s "$RUN/s1/f.bin" "$RUN/c3/f.bin" &&
   grep -q "7903 получено кусков" "$RUN/get_c3.log"; then
    ok "после остановки исходных сидов файл скачан у второго пира (7903)"
else
    fail "не удалось скачать у второго пира (см. get_c3.log)"
fi

# ------------------------------------------------------------------ сценарий 4
echo "Сценарий 4. Раздающий завершён посреди загрузки"
seed s1 big.bin 7904; B1=$LAST
seed s2 big.bin 7905
(cd "$RUN/c4" && exec "$PEER" -t 127.0.0.1:$TP -p 0 get big.bin > "$RUN/get_c4.log" 2>&1) &
C4=$!
# На быстрой машине файл скачается раньше, чем мы успеем убить раздающего,
# поэтому делаем так: ждём первые куски от 7904, "замораживаем" качающего
# (SIGSTOP), убиваем раздающего и "размораживаем" качающего (SIGCONT).
# Так сбой гарантированно случается посреди загрузки на любой машине.
for _ in $(seq 1 500); do
    grep -qE "кусок [0-9]+ .*от 127.0.0.1:7904" "$RUN/c4/peer.log" 2>/dev/null && break
    sleep 0.01
done
kill -STOP $C4
kill $B1; wait $B1 2>/dev/null
kill -CONT $C4
wait $C4
if cmp -s "$RUN/s1/big.bin" "$RUN/c4/big.bin" && grep -q "вернулся в очередь" "$RUN/get_c4.log"; then
    ok "загрузка закончилась за счёт второго пира"
elif cmp -s "$RUN/s1/big.bin" "$RUN/c4/big.bin"; then
    fail "файл скачался, но сбоя раздающего не было (см. get_c4.log)"
else
    fail "загрузка не завершилась (см. get_c4.log)"
fi
rm -f "$RUN"/s1/big.bin "$RUN"/s2/big.bin "$RUN"/c4/big.bin   # 150 МБ больше не нужны

# ------------------------------------------------------------------ сценарий 5
echo "Сценарий 5. Файл 0 байт и файл не кратный размеру куска"
seed s1 empty.bin 7906
seed s1 odd.bin 7907
get c5 empty.bin 0 && cmp -s "$RUN/s1/empty.bin" "$RUN/c5/empty.bin" &&
    ok "0 байт - совпал" || fail "0 байт (см. get_c5.log)"
get c5 odd.bin 0 && cmp -s "$RUN/s1/odd.bin" "$RUN/c5/odd.bin" &&
    ok "40000 байт (16384+16384+7232) - совпал" || fail "40000 байт (см. get_c5.log)"

# ------------------------------------------------------------------ сценарий 6
echo "Сценарий 6. Чужое имя и несуществующий файл"
r=$(ask 7907 "PIECE ../etc/passwd 0")
[ "$r" = "ERR name" ] && ok "PIECE ../etc/passwd 0 -> $r" || fail "PIECE ../etc/passwd 0 -> '$r'"
if (cd "$RUN/c5" && "$PEER" -t 127.0.0.1:$TP -p 0 get nope.bin 2>&1 | grep -q NOFILE); then
    ok "GET несуществующего файла -> NOFILE"
else
    fail "GET несуществующего файла не дал NOFILE"
fi

# ------------------------------------------------------------------ сценарий 7
echo "Сценарий 7. Раздающий отдаёт испорченные данные"
seed s3 bad.bin 7908                     # трекер запомнил правильный хеш...
printf 'XXXX' | dd of="$RUN/s3/bad.bin" bs=1 seek=50000 conv=notrunc 2>/dev/null   # ...а файл испортили
# С М2.1 испорченный кусок ловится сразу по его хешу и в файл не попадает
# (в карте .part.map он остаётся "0"), готовый файл bad.bin не появляется.
# Без метафайла сработала бы проверка общего хеша - подходит любой вариант.
bad_piece=$((50000 / 16384))
if ! get c5 bad.bin 0 && [ ! -e "$RUN/c5/bad.bin" ] &&
   { grep -q "Хеш не совпал" "$RUN/get_c5.log" ||
     { grep -q "кусок $bad_piece от .* испорчен" "$RUN/get_c5.log" &&
       [ "$(tail -n +2 "$RUN/c5/bad.bin.part.map" | cut -c$((bad_piece + 1)))" = "0" ]; }; }; then
    ok "хеш куска $bad_piece не совпал, испорченные данные отброшены, файла нет"
else
    fail "испорченный файл не отброшен (см. get_c5.log)"
fi

# ------------------------------------------------------------------ сценарий 8
echo "Сценарий 8. 20 одновременных клиентов на трекере и на пире"
cpids=""
for i in $(seq 1 20); do
    mkdir -p "$RUN/m$i"
    (cd "$RUN/m$i" && exec "$PEER" -t 127.0.0.1:$TP -p 0 get odd.bin > "$RUN/m$i/get.log" 2>&1) &
    cpids="$cpids $!"
done
wait $cpids
n=0
for i in $(seq 1 20); do cmp -s "$RUN/s1/odd.bin" "$RUN/m$i/odd.bin" && n=$((n + 1)); done
if [ $n -eq 20 ] && kill -0 $TRACKER_PID 2>/dev/null && [ "$(ask 7907 'PIECE odd.bin 2' | cut -d' ' -f1)" = "DATA" ]; then
    ok "20 из 20 скачали, трекер и раздающий живы"
else
    fail "скачали $n из 20, либо трекер/раздающий упал"
fi

# ================================================================ модификации
echo
echo "Модификации"

# М1.3: LIST - первая строка ответа "FILES <N>"
r=$(ask $TP "LIST")
[[ "$r" =~ ^FILES\ [0-9]+$ ]] && ok "М1.3 LIST -> $r" || fail "М1.3 LIST -> '$r'"

# М1.1: опции getopt. Два раздающих одного файла с разным -s и качающий
# со своим -s: размер куска берётся у трекера (от первого объявившего = 4096),
# поэтому все договариваются, и файл качается у обоих. Каталог - через -d.
"$PEER" -d "$RUN/s4" -t 127.0.0.1:$TP -p 7909 -s 4096 seed p.bin > "$RUN/seed_s4.log" 2>&1 &
PIDS="$PIDS $!"; wait_port 7909
"$PEER" -d "$RUN/s5" -t 127.0.0.1:$TP -p 7910 -s 16384 seed p.bin > "$RUN/seed_s5.log" 2>&1 &
PIDS="$PIDS $!"; wait_port 7910
"$PEER" -d "$RUN/c6" -t 127.0.0.1:$TP -s 65536 get p.bin > "$RUN/get_c6.log" 2>&1
if cmp -s "$RUN/s4/p.bin" "$RUN/c6/p.bin" && grep -q "кусок 4096 байт" "$RUN/get_c6.log" &&
   [ "$(grep -c 'получено кусков' "$RUN/get_c6.log")" -eq 2 ]; then
    ok "М1.1 раздающие с -s 4096 и -s 16384, качающий с -s 65536: файл скачан у обоих кусками по 4096"
else
    fail "М1.1 разные размеры куска (см. get_c6.log)"
fi
r1=$(ask 7910 "PIECE p.bin 0 2048"); r2=$(ask 7910 "PIECE p.bin 0 5")
[ "$r1" = "DATA 2048" ] && [ "$r2" = "ERR piece" ] &&
    ok "М1.1 PIECE с размером куска: 2048 -> $r1, 5 -> $r2" || fail "М1.1 PIECE с размером: '$r1' / '$r2'"

# М1.2: прогресс. Качаем 30 МБ и посреди загрузки на 1.6 с "замораживаем"
# раздающего - прогресс должен продолжать обновляться (проценты стоят,
# скорость 0). Проверяем, что проценты сходятся с МБ, не убывают,
# и что итоговая средняя скорость = размер / время.
"$PEER" -d "$RUN/s6" -t 127.0.0.1:$TP -p 7911 seed slow.bin > "$RUN/seed_s6.log" 2>&1 &
S6=$!; PIDS="$PIDS $S6"; wait_port 7911
"$PEER" -d "$RUN/c7" -t 127.0.0.1:$TP get slow.bin > "$RUN/get_c7.log" 2>&1 &
C7=$!
for _ in $(seq 1 500); do
    grep -qE "кусок [0-9]+ .*от" "$RUN/c7/peer.log" 2>/dev/null && break
    sleep 0.01
done
kill -STOP $S6; sleep 1.6; kill -CONT $S6
wait $C7
# Строка: "... Прогресс slow.bin:   7.9%  2.2/28.6 МБ  0.0 МБ/с  осталось 0:12"
check=$(grep "Прогресс" "$RUN/get_c7.log" | sed 's/.*slow.bin: *//' | LC_ALL=C awk '
    { pct = $1 + 0; split($2, mb, "/"); spd = $4 + 0
      want = 100 * mb[1] / mb[2]
      if (pct - want > 0.2 || want - pct > 0.2) bad++   # проценты сходятся с МБ
      if (pct < prev) bad++                             # не убывают
      if (spd == 0 && pct < 100) paused++               # обновлялся и во время паузы
      prev = pct; n++ }
    END { printf "%d %d %d", n, bad + 0, paused + 0 }')
read -r n bad paused <<< "$check"
avg_ok=$(grep "Скачано" "$RUN/get_c7.log" | sed 's/.*Скачано //' | LC_ALL=C awk '
    { mb = $1; t = $4; avg = $8; e = mb / t; d = (avg - e) / e
      print (d < 0.02 && d > -0.02) ? "yes" : "no" }')
if [ "$n" -ge 3 ] && [ "$bad" -eq 0 ] && [ "$paused" -ge 2 ] && [ "$avg_ok" = "yes" ] &&
   cmp -s "$RUN/s6/slow.bin" "$RUN/c7/slow.bin"; then
    ok "М1.2 прогресс: $n обновлений, во время паузы $paused, проценты и скорость сходятся"
else
    fail "М1.2 прогресс: обновлений $n, ошибок $bad, на паузе $paused, средняя скорость: $avg_ok (см. get_c7.log)"
fi

# М2.1: хеш каждого куска. Два раздающих, у одного файл испорчен целиком
# уже после запуска (его метафайл построен по правильному файлу). Каждый
# кусок от него отбрасывается и берётся у второго; файл собирается целым.
"$PEER" -d "$RUN/s8" -t 127.0.0.1:$TP -p 7912 seed q.bin > "$RUN/seed_s8.log" 2>&1 &
PIDS="$PIDS $!"; wait_port 7912
"$PEER" -d "$RUN/s9" -t 127.0.0.1:$TP -p 7913 seed q.bin > "$RUN/seed_s9.log" 2>&1 &
PIDS="$PIDS $!"; wait_port 7913
head -c 1000000 /dev/urandom > "$RUN/s9/q.tmp" && cat "$RUN/s9/q.tmp" > "$RUN/s9/q.bin"   # подмена содержимого
"$PEER" -d "$RUN/c9" -t 127.0.0.1:$TP get q.bin > "$RUN/get_c9.log" 2>&1
bad=$(grep -c "от 127.0.0.1:7913 испорчен" "$RUN/get_c9.log")
if cmp -s "$RUN/s8/q.bin" "$RUN/c9/q.bin" && [ "$bad" -ge 1 ] &&
   ! grep -q "от 127.0.0.1:7913 получено" "$RUN/get_c9.log"; then
    ok "М2.1 испорченных кусков от плохого раздающего: $bad, все отброшены и взяты у другого"
else
    fail "М2.1 испорченный раздающий (см. get_c9.log)"
fi

# М2.3 + М2.1: докачка после kill -9 и перекачка ровно одного испорченного куска.
# 1) Качаем mid.bin, посреди загрузки "замораживаем" раздающего и убиваем
#    качающего через kill -9 - остаются mid.bin.part и mid.bin.part.map.
# 2) Портим один уже скачанный кусок прямо в mid.bin.part.
# 3) Повторный запуск должен скачать только недостающие куски + испорченный.
"$PEER" -d "$RUN/s7" -t 127.0.0.1:$TP -p 7914 seed mid.bin > "$RUN/seed_s7.log" 2>&1 &
S7=$!; PIDS="$PIDS $S7"; wait_port 7914
"$PEER" -d "$RUN/c8" -t 127.0.0.1:$TP get mid.bin > "$RUN/get_c8_1.log" 2>&1 &
C8=$!
for _ in $(seq 1 500); do
    [ "$(grep -cE "кусок [0-9]+ .*от" "$RUN/c8/peer.log" 2>/dev/null)" -ge 20 ] && break
    sleep 0.01
done
kill -STOP $S7; sleep 0.3; kill -9 $C8; wait $C8 2>/dev/null; kill -CONT $S7
MAP="$RUN/c8/mid.bin.part.map"
total=489
have=$(tail -n +2 "$MAP" | tr -cd 1 | wc -c)
first=$(tail -n +2 "$MAP" | grep -ob 1 | head -1 | cut -d: -f1)      # номер первого готового куска
printf 'XXXX' | dd of="$RUN/c8/mid.bin.part" bs=1 seek=$((first * 16384 + 100)) conv=notrunc 2>/dev/null
"$PEER" -d "$RUN/c8" -t 127.0.0.1:$TP get mid.bin > "$RUN/get_c8_2.log" 2>&1
got=$(grep -o "получено кусков: [0-9]*" "$RUN/get_c8_2.log" | LC_ALL=C awk '{s += $3} END {print s + 0}')
want=$((total - have + 1))
if [ "$have" -gt 0 ] && [ "$have" -lt $total ] && [ "$got" -eq "$want" ] &&
   grep -q "кусок $first в mid.bin.part испорчен" "$RUN/get_c8_2.log" &&
   cmp -s "$RUN/s7/mid.bin" "$RUN/c8/mid.bin" && [ ! -e "$MAP" ]; then
    ok "М2.3 после kill -9 было $have из $total, докачано $got = недостающие + 1 испорченный (М2.1)"
else
    fail "М2.3 докачка: было $have, докачано $got, ждали $want (см. get_c8_2.log)"
fi

# М3.2 + М3.1.
# 1) Пир P (порт 7916) качает r.bin с единственного раздающего F2 (7915) и с
#    самого начала раздаёт скачанное. Посреди загрузки F2 убиваем: P остаётся
#    с частью кусков и продолжает их раздавать.
# 2) Запускаем полного раздающего F1 (7917).
# 3) Качающий C видит F2 (мёртв), P (часть кусков) и F1 (всё). Куски, которых
#    нет у P, - редкие (есть у 1 пира), остальные - у 2 пиров.
# М3.2: C получил куски от P, который так и не докачал файл.
# М3.1: F1 отдавал куски по редкости - сначала все "у 1", потом "у 2".
"$PEER" -d "$RUN/s10" -t 127.0.0.1:$TP -p 7915 seed r.bin > "$RUN/seed_s10.log" 2>&1 &
F2=$!; PIDS="$PIDS $F2"; wait_port 7915
"$PEER" -d "$RUN/c10" -t 127.0.0.1:$TP -p 7916 get r.bin > "$RUN/get_c10.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 500); do
    [ "$(grep -cE "кусок [0-9]+ .*от" "$RUN/c10/peer.log" 2>/dev/null)" -ge 20 ] && break
    sleep 0.01
done
kill -STOP $F2; kill -9 $F2; wait $F2 2>/dev/null
for _ in $(seq 1 100); do
    grep -q "Продолжаю раздавать" "$RUN/get_c10.log" && break
    sleep 0.1
done
p_have=$(tail -n +2 "$RUN/c10/r.bin.part.map" 2>/dev/null | tr -cd 1 | wc -c)
"$PEER" -d "$RUN/s11" -t 127.0.0.1:$TP -p 7917 seed r.bin > "$RUN/seed_s11.log" 2>&1 &
PIDS="$PIDS $!"; wait_port 7917
"$PEER" -d "$RUN/c11" -t 127.0.0.1:$TP get r.bin > "$RUN/get_c11.log" 2>&1
from_p=$(grep -o "от 127.0.0.1:7916 получено кусков: [0-9]*" "$RUN/get_c11.log" | LC_ALL=C awk '{print $5}')
if cmp -s "$RUN/s11/r.bin" "$RUN/c11/r.bin" && [ "${from_p:-0}" -gt 0 ] && [ ! -e "$RUN/c10/r.bin" ]; then
    ok "М3.2 у недокачавшего пира было $p_have из 489 кусков, третий пир получил от него $from_p"
else
    fail "М3.2 раздача во время загрузки: у P $p_have кусков, от него получено ${from_p:-0} (см. get_c11.log)"
fi
# Последовательность редкости кусков, которые отдал F1: должна не убывать
seq_f1=$(grep -oE "кусок [0-9]+ \(есть у [0-9]+ пиров\) от 127.0.0.1:7917" "$RUN/c11/peer.log" |
         sed -E 's/.*есть у ([0-9]+) пиров.*/\1/' | uniq -c | LC_ALL=C awk '{printf "%s у %s; ", $1, $2}')
sorted=$(grep -oE "кусок [0-9]+ \(есть у [0-9]+ пиров\) от 127.0.0.1:7917" "$RUN/c11/peer.log" |
         sed -E 's/.*есть у ([0-9]+) пиров.*/\1/' | sort -c -n 2>/dev/null && echo yes)
if [ "$sorted" = "yes" ] && echo "$seq_f1" | grep -q "у 1;" && grep -q "Rarest first" "$RUN/get_c11.log"; then
    ok "М3.1 rarest first: F1 отдавал куски по порядку редкости: $seq_f1"
else
    fail "М3.1 порядок кусков от F1: $seq_f1 (см. c11/peer.log)"
fi

# М1.5: журналы в файлах, у каждой строки метка времени и уровень,
# и по журналам виден ход сценариев (объявления, куски, сбой в сценарии 4)
TS='^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3} \[(INFO |WARN |ERROR|DEBUG)\] '
bad=$(cat "$RUN/tracker.log" "$RUN"/s1/peer.log "$RUN"/c4/peer.log | grep -cvE "$TS")
if [ -s "$RUN/tracker.log" ] && [ "$bad" -eq 0 ] &&
   grep -q "\[A\] .* раздаёт f.bin -> OK" "$RUN/tracker.log" &&
   grep -q "PIECE f.bin 0 16384 -> DATA 16384" "$RUN/s1/peer.log" &&
   grep -qE "\[WARN \] peer:get  \[!\] .* вернулся в очередь" "$RUN/c4/peer.log"; then
    ok "М1.5 журналы tracker.log и peer.log: время, уровень, ход сценариев"
else
    fail "М1.5 журнал (строк без метки времени: $bad)"
fi

# ------------------------------------------------------------------ итог
echo
echo "Итого: пройдено $PASS, не пройдено $FAIL. Журналы: $RUN"
[ $FAIL -eq 0 ]
