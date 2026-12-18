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

# Ждёт строку $2 в файле $1 (не дольше 5 сек). Порт пир открывает раньше,
# чем объявляется трекеру (ФТ-7), поэтому готовность раздающего - это строка "Раздаю"
wait_log() {
    for _ in $(seq 1 50); do
        grep -q "$2" "$1" 2>/dev/null && return 0
        sleep 0.1
    done
    echo "  в $1 так и не появилось '$2'"
    return 1
}

# seed <папка> <файл> <порт> - запустить раздающего фоном, вернуть его PID в LAST
seed() {
    (cd "$RUN/$1" && exec "$PEER" -t 127.0.0.1:$TP -p "$3" seed "$2" > "$RUN/seed_$1_$3.log" 2>&1) &
    LAST=$!
    PIDS="$PIDS $LAST"
    wait_log "$RUN/seed_$1_$3.log" "Раздаю $2"
}

# get <папка> <файл> <порт> - скачать (порт 0 - только скачать). Журнал в get_<папка>.log
get() {
    (cd "$RUN/$1" && exec "$PEER" -t 127.0.0.1:$TP -p "$3" get "$2" > "$RUN/get_$1.log" 2>&1)
}

# Отправляет команду на порт $1 и выводит весь ответ "<ТЕГ> <N>" + N строк (для LIST)
ask_list() {
    exec 3<>/dev/tcp/127.0.0.1/"$1" || return 1
    printf '%s\n' "$2" >&3
    local head n line
    read -r -t 5 head <&3
    n=${head##* }
    for _ in $(seq 1 "$n"); do read -r -t 5 line <&3 && echo "$line"; done
    exec 3<&-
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
mkdir -p "$RUN"/{s1,s2,s3,s4,s5,s6,s7,s8,s9,s10,s11,s12,s13,s14,s15,s17,s18,c1,c2,c3,c4,c5,c6,c7,c8,c9,c10,c11,c12,c13,c14,c15,j1,j2}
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
head -c 100000   /dev/urandom > "$RUN/s12/z.bin"        # для М2.2 (живость)
# Для М2.5: три файла для раздачи и то, что раздавать нельзя
head -c 600000 /dev/urandom > "$RUN/s13/dir_a.bin"
head -c 500000 /dev/urandom > "$RUN/s13/dir_b.txt"
: > "$RUN/s13/dir_c.dat"
echo secret > "$RUN/s13/.hidden"                        # скрытый
head -c 100 /dev/urandom > "$RUN/s13/junk.bin.part"     # недокачанный
mkdir "$RUN/s13/subdir"                                 # подкаталог
ln -s /etc/passwd "$RUN/s13/link.txt"                   # символическая ссылка
head -c 4194304 /dev/urandom > "$RUN/s14/u.bin"         # для М2.4, ровно 4 МБ
cp "$RUN/s14/u.bin" "$RUN/s15/"
for m in m1 m2 m3; do head -c 2097152 /dev/urandom > "$RUN/s17/$m.bin"; done   # для М3.5, по 2 МБ
cp "$RUN"/s17/m*.bin "$RUN/s18/"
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
# То же под valgrind: отдельные трекер и раздающий, 20 клиентов, затем штатная остановка
if command -v valgrind > /dev/null; then
    mkdir -p "$RUN/vg"
    cp "$RUN/s1/odd.bin" "$RUN/vg/"
    (cd "$RUN/vg" && exec valgrind --leak-check=full --log-file="$RUN/vg/tracker.vg" "$TRACKER" -p 9902 -l t.log > /dev/null 2>&1) &
    VT=$!; wait_port 9902
    (cd "$RUN/vg" && exec valgrind --leak-check=full --log-file="$RUN/vg/peer.vg" "$PEER" -t 127.0.0.1:9902 -p 7933 -l p.log seed odd.bin > /dev/null 2>&1) &
    VP=$!; wait_log "$RUN/vg/p.log" "Раздаю"
    cpids=""
    for i in $(seq 1 20); do
        mkdir -p "$RUN/vg/c$i"
        "$PEER" -d "$RUN/vg/c$i" -t 127.0.0.1:9902 get odd.bin > /dev/null 2>&1 &
        cpids="$cpids $!"
    done
    wait $cpids
    n=0
    for i in $(seq 1 20); do cmp -s "$RUN/s1/odd.bin" "$RUN/vg/c$i/odd.bin" && n=$((n + 1)); done
    kill -INT $VP $VT; wait $VP $VT 2>/dev/null
    leaks=$(cat "$RUN/vg/tracker.vg" "$RUN/vg/peer.vg" | grep -E "(definitely|indirectly) lost:" | grep -vc " 0 bytes")
    invalid=$(cat "$RUN/vg/tracker.vg" "$RUN/vg/peer.vg" | grep -cE "Invalid (read|write)|uninitialised")
    if [ $n -eq 20 ] && [ "$leaks" -eq 0 ] && [ "$invalid" -eq 0 ] &&
       [ "$(grep -c 'definitely lost: 0 bytes' "$RUN/vg/tracker.vg" "$RUN/vg/peer.vg" | grep -c ':1')" -eq 2 ]; then
        ok "под valgrind: 20 из 20, утечек и ошибок памяти у трекера и раздающего нет"
    else
        fail "под valgrind: скачали $n из 20, утечек $leaks, ошибок памяти $invalid (см. vg/*.vg)"
    fi
else
    echo "  [--]   valgrind не установлен - проверку утечек пропускаю"
fi

# ================================================================ модификации
echo
echo "Модификации"

# М1.3: LIST на заполненной таблице: N совпадает с числом строк, f.bin и odd.bin
# в списке с правильным размером (пустая и переполненная таблица - ниже, у второго трекера)
r=$(ask $TP "LIST")
lines=$(ask_list $TP "LIST")
nl=$(printf '%s\n' "$lines" | grep -c .)
if [[ "$r" =~ ^FILES\ [0-9]+$ ]] && [ "${r#FILES }" -eq "$nl" ] &&
   printf '%s\n' "$lines" | grep -qE "^odd\.bin 40000 [1-9]" &&
   printf '%s\n' "$lines" | grep -qE "^f\.bin 1000000 [0-9]+"; then
    ok "М1.3 LIST на заполненной таблице -> $r, строк $nl, размеры верные"
else
    fail "М1.3 LIST -> '$r', строк $nl"
fi

# М1.1: опции getopt. Два раздающих одного файла с разным -s и качающий
# со своим -s: размер куска берётся у трекера (от первого объявившего = 4096),
# поэтому все договариваются, и файл качается у обоих. Каталог - через -d.
"$PEER" -d "$RUN/s4" -t 127.0.0.1:$TP -p 7909 -s 4096 seed p.bin > "$RUN/seed_s4.log" 2>&1 &
PIDS="$PIDS $!"; wait_log "$RUN/seed_s4.log" "Раздаю"
"$PEER" -d "$RUN/s5" -t 127.0.0.1:$TP -p 7910 -s 16384 seed p.bin > "$RUN/seed_s5.log" 2>&1 &
PIDS="$PIDS $!"; wait_log "$RUN/seed_s5.log" "Раздаю"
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
S6=$!; PIDS="$PIDS $S6"; wait_log "$RUN/seed_s6.log" "Раздаю"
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
      # МБ напечатаны с точностью 0.1 (ошибка до 0.05 МБ), проценты - тоже до 0.1:
      # для 28.6 МБ это до 0.05/28.6*100 + 0.05 = 0.23%, отсюда допуск 0.3
      if (pct - want > 0.3 || want - pct > 0.3) bad++   # проценты сходятся с МБ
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
PIDS="$PIDS $!"; wait_log "$RUN/seed_s8.log" "Раздаю"
"$PEER" -d "$RUN/s9" -t 127.0.0.1:$TP -p 7913 seed q.bin > "$RUN/seed_s9.log" 2>&1 &
PIDS="$PIDS $!"; wait_log "$RUN/seed_s9.log" "Раздаю"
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
S7=$!; PIDS="$PIDS $S7"; wait_log "$RUN/seed_s7.log" "Раздаю"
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
F2=$!; PIDS="$PIDS $F2"; wait_log "$RUN/seed_s10.log" "Раздаю"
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
PIDS="$PIDS $!"; wait_log "$RUN/seed_s11.log" "Раздаю"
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

# М2.2: живость. Пиры повторяют ANNOUNCE раз в N = 1 с, трекер удаляет записи
# старше 3N = 3 с (как в ТЗ). Отдельный трекер.
TP2=9901
(cd "$RUN" && exec "$TRACKER" -p $TP2 -e 3 -l tracker2.log > "$RUN/tracker2_out.log" 2>&1) &
PIDS="$PIDS $!"; wait_port $TP2
r=$(ask $TP2 "LIST")                     # М1.3: пустая таблица
[ "$r" = "FILES 0" ] && ok "М1.3 LIST на пустой таблице -> $r" || fail "М1.3 LIST на пустой таблице -> '$r'"
"$PEER" -d "$RUN/s12" -t 127.0.0.1:$TP2 -p 7918 -r 1 seed z.bin > "$RUN/seed_s12a.log" 2>&1 &
PA=$!; PIDS="$PIDS $PA"; wait_log "$RUN/seed_s12a.log" "Раздаю"
"$PEER" -d "$RUN/s12" -t 127.0.0.1:$TP2 -p 7919 -r 1 seed z.bin > "$RUN/seed_s12b.log" 2>&1 &
PB=$!; PIDS="$PIDS $PB"; wait_log "$RUN/seed_s12b.log" "Раздаю"
npeers() { ask $TP2 "GET z.bin" | LC_ALL=C awk '{print ($1 == "FILE") ? $4 : 0}'; }
sleep 4
n_alive=$(npeers)                        # прошло больше TTL - оба живы за счёт повторов
kill -9 $PA; wait $PA 2>/dev/null        # A падает и не успевает сказать UNREGISTER
t0=$(date +%s.%N)
for _ in $(seq 1 60); do [ "$(npeers)" = "1" ] && break; sleep 0.1; done
n_after_kill=$(npeers)
gone_in=$(LC_ALL=C awk -v a="$(date +%s.%N)" -v b="$t0" 'BEGIN { printf "%.1f", a - b }')
kill $PB; wait $PB 2>/dev/null           # B завершается штатно - говорит UNREGISTER
r_after_term=$(ask $TP2 "GET z.bin")
if [ "$n_alive" = "2" ] && [ "$n_after_kill" = "1" ] && [ "$r_after_term" = "NOFILE" ] &&
   grep -q "\[E\] 127.0.0.1:7918 .* удалён" "$RUN/tracker2.log" &&
   grep -q "\[U\] 127.0.0.1:7919 больше не раздаёт z.bin -> OK" "$RUN/tracker2.log"; then
    ok "М2.2 повторы держат запись дольше TTL; после kill -9 пир пропал через $gone_in с; после kill (UNREGISTER) - сразу NOFILE"
else
    fail "М2.2 живость: живых $n_alive (ждали 2), после kill -9: $n_after_kill (ждали 1), после UNREGISTER: '$r_after_term' (см. tracker2.log)"
fi

# М1.3 и ФТ-5: переполненная таблица. 64 файла заполняют таблицу, 65-й получает
# ERR full, LIST показывает ровно 64
H64=$(printf 'a%.0s' $(seq 1 64))
exec 3<>/dev/tcp/127.0.0.1/$TP2
for i in $(seq 1 65); do printf 'ANNOUNCE full%d.bin 10 %s 7000\n' $i $H64 >&3; done
replies=""
for i in $(seq 1 65); do read -r -t 5 line <&3; replies="$replies$line;"; done
exec 3<&-
full_list=$(ask $TP2 "LIST")
if [ "$(echo "$replies" | tr ';' '\n' | grep -c '^OK$')" -eq 64 ] && echo "$replies" | grep -q ";ERR full;$" &&
   [ "$full_list" = "FILES 64" ]; then
    ok "М1.3 переполненная таблица: 64 раза OK, 65-й - ERR full (ФТ-5), LIST -> $full_list"
else
    fail "М1.3 переполненная таблица: LIST -> '$full_list', ответы: ${replies:0:80}..."
fi

# М2.5: раздача каталога. Один пир раздаёт все обычные файлы каталога -
# каждый объявлен трекеру; два разных файла качаются у него одновременно
# (отдача 512 КБ/с, чтобы загрузки заметно пересеклись по времени); скрытые,
# .part, подкаталоги и символические ссылки не раздаются; при выходе снимаются все.
"$PEER" -d "$RUN/s13" -t 127.0.0.1:$TP -p 7920 -U 512 seeddir > "$RUN/seed_s13.log" 2>&1 &
PD=$!; PIDS="$PIDS $PD"; wait_log "$RUN/seed_s13.log" "Раздаю каталог"
listed=$(ask_list $TP "LIST" | awk '{print $1}' | grep -E "^(dir_|\.hidden|junk|subdir|link)" | sort | tr '\n' ' ')
got_all=yes
gp=""
for f in dir_a.bin dir_b.txt dir_c.dat; do # три отдельных процесса одновременно
    "$PEER" -d "$RUN/c12" -t 127.0.0.1:$TP get $f > "$RUN/get_c12_$f.log" 2>&1 &
    gp="$gp $!"
done
wait $gp
for f in dir_a.bin dir_b.txt dir_c.dat; do cmp -s "$RUN/s13/$f" "$RUN/c12/$f" || got_all=no; done
ts() { grep "$2" "$1" | head -1 | cut -c1-23; } # метка времени строки
a0=$(ts "$RUN/get_c12_dir_a.bin.log" "раунд 1"); a1=$(ts "$RUN/get_c12_dir_a.bin.log" "Готово")
b0=$(ts "$RUN/get_c12_dir_b.txt.log" "раунд 1"); b1=$(ts "$RUN/get_c12_dir_b.txt.log" "Готово")
overlap=no # каждая загрузка началась раньше, чем закончилась другая
[[ -n "$a0" && -n "$b1" && "$a0" < "$b1" && "$b0" < "$a1" ]] && overlap=yes
kill $PD; wait $PD 2>/dev/null
left=$(ask_list $TP "LIST" | awk '{print $1}' | grep -c "^dir_")
if [ "$listed" = "dir_a.bin dir_b.txt dir_c.dat " ] && [ $got_all = yes ] && [ $overlap = yes ] && [ "$left" -eq 0 ]; then
    ok "М2.5 каталог: в LIST ровно $listed- dir_a.bin и dir_b.txt качались одновременно; после выхода сняты все"
else
    fail "М2.5 каталог: в LIST '$listed', скачались: $got_all, одновременно: $overlap, осталось после выхода: $left (см. seed_s13.log)"
fi

# М3.3: раздающий на epoll. 500 соединений одновременно, каждое просит кусок;
# плюс "медленный" клиент шлёт 200 запросов и не читает ответы. Все 500 должны
# получить свои куски, а потоков у раздающего - не больше 3 (epoll, сигналы,
# повторный ANNOUNCE): ни одного потока на соединение.
"$PEER" -d "$RUN/s1" -t 127.0.0.1:$TP -p 7921 seed odd.bin > "$RUN/seed_epoll.log" 2>&1 &
PE=$!; PIDS="$PIDS $PE"; wait_log "$RUN/seed_epoll.log" "Раздаю"
res=$(python3 -I - 7921 $PE <<'PY'
import socket, sys
port, pid = int(sys.argv[1]), sys.argv[2]
slow = socket.create_connection(("127.0.0.1", port))
slow.sendall(b"PIECE odd.bin 0\n" * 200)                 # шлёт и не читает
socks = [socket.create_connection(("127.0.0.1", port)) for _ in range(500)]
for i, s in enumerate(socks):
    s.sendall(b"PIECE odd.bin %d\n" % (i % 3))
threads = max_threads = 0
ok = 0
for i, s in enumerate(socks):
    f = s.makefile("rb")
    hdr = f.readline().split()
    want = 7232 if i % 3 == 2 else 16384
    if hdr == [b"DATA", str(want).encode()] and len(f.read(want)) == want:
        ok += 1
    if i % 50 == 0:                                      # потоки раздающего прямо во время нагрузки
        for line in open("/proc/%s/status" % pid):
            if line.startswith("Threads:"):
                max_threads = max(max_threads, int(line.split()[1]))
print(ok, max_threads)
PY
)
read -r served threads <<< "$res"
if [ "${served:-0}" -eq 500 ] && [ "${threads:-99}" -le 3 ] && kill -0 $PE 2>/dev/null; then
    ok "М3.3 epoll: 500 одновременных соединений обслужены, потоков у раздающего: $threads"
else
    fail "М3.3 epoll: обслужено ${served:-0} из 500, потоков ${threads:-?} (см. seed_epoll.log)"
fi

# М1.4: лимит клиентов. Раздающий с -u 2: два клиента заняли места - третий
# получает ERR busy; обычная загрузка в это время идёт у других раздающих
# (у этого в журнале "занят"); когда место освободилось - снова обслуживает.
"$PEER" -d "$RUN/s1" -t 127.0.0.1:$TP -p 7922 -u 2 seed odd.bin > "$RUN/seed_busy.log" 2>&1 &
PIDS="$PIDS $!"; wait_log "$RUN/seed_busy.log" "Раздаю"
res=$(python3 -I - 7922 "$PEER" "$RUN/c13" 127.0.0.1:$TP <<'PY'
import socket, subprocess, sys
port, peer, cdir, tracker = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
def piece(s):
    s.sendall(b"PIECE odd.bin 0\n")
    f = s.makefile("rb")
    line = f.readline().strip().decode()
    if line.startswith("DATA"): f.read(int(line.split()[1]))
    return line
a = socket.create_connection(("127.0.0.1", port)); ra = piece(a)
b = socket.create_connection(("127.0.0.1", port)); rb = piece(b)
c = socket.create_connection(("127.0.0.1", port)); rc = piece(c)
closed = c.recv(10) == b""                               # после ERR busy соединение закрыто
log = subprocess.run([peer, "-d", cdir, "-t", tracker, "get", "odd.bin"],
                     capture_output=True, text=True).stdout + ""
a.close()
import time; time.sleep(0.3)
d = socket.create_connection(("127.0.0.1", port)); rd = piece(d)
print(ra, rb, rc, closed, rd, sep="|")
PY
)
IFS='|' read -r ra rb rc closed rd <<< "$res"
if [ "$ra" = "DATA 16384" ] && [ "$rb" = "DATA 16384" ] && [ "$rc" = "ERR busy" ] && [ "$closed" = "True" ] &&
   [ "$rd" = "DATA 16384" ] && cmp -s "$RUN/s1/odd.bin" "$RUN/c13/odd.bin" &&
   grep -q "7922 занят (ERR busy)" "$RUN/c13/peer.log"; then
    ok "М1.4 -u 2: двое обслужены, третий - $rc; загрузка шла у других; место освободилось - снова $rd"
else
    fail "М1.4 лимит: '$ra' '$rb' '$rc' закрыто=$closed, после освобождения '$rd' (см. seed_busy.log, c13/peer.log)"
fi

# М2.4: ограничение скорости, лимит 2048 КБ/с = 2 МБ/с, файл 4 МБ.
# Отдача: раздающий с -U. Скачивание: качающий с -D у двух раздающих без
# ограничения (лимит общий на все потоки). Скорость = размер / время загрузки
# должна быть не больше лимита + 10% (и не меньше 70% - ограничитель не тормозит зря).
speed_of() { # МБ/с по строке "Скачано ... за T с" из журнала $1
    grep "Скачано" "$1" | sed 's/.* за \([0-9.]*\) с.*/\1/' |
        LC_ALL=C awk '{ printf "%.2f", 4194304 / 1048576 / $1 }'
}
in_range() { LC_ALL=C awk -v v="$1" 'BEGIN { exit !(v <= 2.2 && v >= 1.4) }'; }
"$PEER" -d "$RUN/s14" -t 127.0.0.1:$TP -p 7924 -U 2048 seed u.bin > "$RUN/seed_s14.log" 2>&1 &
SU=$!; PIDS="$PIDS $SU"; wait_log "$RUN/seed_s14.log" "Раздаю"
"$PEER" -d "$RUN/c14" -t 127.0.0.1:$TP get u.bin > "$RUN/get_c14.log" 2>&1
up=$(speed_of "$RUN/get_c14.log")
kill $SU; wait $SU 2>/dev/null
"$PEER" -d "$RUN/s14" -t 127.0.0.1:$TP -p 7925 seed u.bin > "$RUN/seed_s14b.log" 2>&1 &
PIDS="$PIDS $!"; wait_log "$RUN/seed_s14b.log" "Раздаю"
"$PEER" -d "$RUN/s15" -t 127.0.0.1:$TP -p 7926 seed u.bin > "$RUN/seed_s15.log" 2>&1 &
PIDS="$PIDS $!"; wait_log "$RUN/seed_s15.log" "Раздаю"
"$PEER" -d "$RUN/c15" -t 127.0.0.1:$TP -D 2048 get u.bin > "$RUN/get_c15.log" 2>&1
down=$(speed_of "$RUN/get_c15.log")
if in_range "$up" && in_range "$down" && cmp -s "$RUN/s14/u.bin" "$RUN/c14/u.bin" &&
   cmp -s "$RUN/s14/u.bin" "$RUN/c15/u.bin" && [ "$(grep -c 'получено кусков' "$RUN/get_c15.log")" -eq 2 ]; then
    ok "М2.4 лимит 2 МБ/с: отдача ${up} МБ/с, скачивание у двух раздающих ${down} МБ/с"
else
    fail "М2.4 скорость: отдача '${up}', скачивание '${down}' МБ/с при лимите 2 (см. get_c14.log, get_c15.log)"
fi

# М3.4: choking по ТЗ - "пир, который только качает и ничего не отдаёт, получает
# меньше трафика". Раздача из двух обменивающихся пиров и трёх "пиявок":
#   A (-k 2: одно место лучшему по отдаче НАМ, одно оптимистичное; отдача 256 КБ/с)
#     - у него все куски файла, кроме первых 32;
#   B - у него только первые 32 куска: B качает у A и сам отдаёт A недостающее;
#   L1..L3 - качают без -p, никому ничего не отдают.
# Исходный раздающий S нужен только чтобы трекер знал файл, и сразу убивается.
# За 12 с A должен отдать B больше, чем любому из пиявок.
mkdir -p "$RUN"/{t4s,t4a,t4b,t4l1,t4l2,t4l3}
head -c 4194304 /dev/urandom > "$RUN/t4s/x.bin"
"$PEER" -d "$RUN/t4s" -t 127.0.0.1:$TP -p 7930 seed x.bin > "$RUN/seed_t4s.log" 2>&1 &
PS4=$!; wait_log "$RUN/seed_t4s.log" "Раздаю"
for x in t4a t4b; do cp "$RUN/t4s/x.bin" "$RUN/$x/x.bin.part"; cp "$RUN/t4s/x.bin.meta" "$RUN/$x/"; done
python3 -I - "$RUN" "$(sha256sum "$RUN/t4s/x.bin" | cut -d' ' -f1)" <<'PY'
import sys
run, h = sys.argv[1], sys.argv[2]
hdr = "P2PMAP 4194304 16384 %s\n" % h
open(run + "/t4a/x.bin.part.map", "w").write(hdr + "".join("0" if i < 32 else "1" for i in range(256)))
open(run + "/t4b/x.bin.part.map", "w").write(hdr + "".join("1" if i < 32 else "0" for i in range(256)))
PY
kill -9 $PS4; wait $PS4 2>/dev/null
"$PEER" -d "$RUN/t4a" -t 127.0.0.1:$TP -p 7931 -k 2 -U 256 get x.bin > "$RUN/get_t4a.log" 2>&1 &
P4A=$!; PIDS="$PIDS $P4A"; sleep 0.3
"$PEER" -d "$RUN/t4b" -t 127.0.0.1:$TP -p 7932 -U 64 get x.bin > "$RUN/get_t4b.log" 2>&1 &
P4B=$!; PIDS="$PIDS $P4B"
for l in t4l1 t4l2 t4l3; do
    "$PEER" -d "$RUN/$l" -t 127.0.0.1:$TP get x.bin > "$RUN/get_$l.log" 2>&1 &
    PIDS="$PIDS $!"
done
sleep 12
res=$(python3 -I - "$RUN/t4a/peer.log" <<'PY'
import re, sys, collections
sent = collections.Counter(); max_open = 0
for line in open(sys.argv[1], encoding="utf8"):
    if "Rechoke" not in line: continue
    max_open = max(max_open, int(re.search(r"открыто (\d+)", line).group(1)))
    for port, who, mark, given, my in re.findall(r":(\d+)\[([-\d]+)\]([*+-])\(нам (\d+) КБ, мы (\d+) КБ\)", line):
        sent[who if who != "-" else "L" + port] += int(my)
b = sent.pop("7932", 0)
print(b, max(sent.values(), default=0), len(sent), max_open)
PY
)
read -r b_kb l_kb n_l max4 <<< "$res"
pkill -f -- "-d $RUN/t4" 2>/dev/null
if [ "${b_kb:-0}" -gt "${l_kb:-0}" ] && [ "${n_l:-0}" -ge 2 ] && [ "${max4:-9}" -le 2 ]; then
    ok "М3.4 tit-for-tat: A отдал B (он отдаёт A) ${b_kb} КБ, пиявкам - не больше ${l_kb} КБ каждой; открыто не больше $max4"
else
    fail "М3.4 choking: B получил ${b_kb:-?} КБ, пиявка - до ${l_kb:-?} КБ, пиявок ${n_l:-0}, открыто до ${max4:-?} (см. t4a/peer.log)"
fi

# М3.5: несколько загрузок на общем пуле. Два раздающих по три файла (отдача
# 2 МБ/с, чтобы загрузки шли заметное время); качающий с -j 2 качает все три
# сразу: 6 соединений на 2 потока пула. Загрузки идут одновременно, потоков у
# качающего не больше чем пул + координаторы + 3 служебных (main, сигналы, прогресс).
# И -j 1: пул из одного потока не должен зависнуть.
"$PEER" -d "$RUN/s17" -t 127.0.0.1:$TP -p 7928 -U 2048 seeddir > "$RUN/seed_s17.log" 2>&1 &
PIDS="$PIDS $!"; wait_log "$RUN/seed_s17.log" "Раздаю каталог"
"$PEER" -d "$RUN/s18" -t 127.0.0.1:$TP -p 7929 -U 2048 seeddir > "$RUN/seed_s18.log" 2>&1 &
PIDS="$PIDS $!"; wait_log "$RUN/seed_s18.log" "Раздаю каталог"
"$PEER" -d "$RUN/j1" -t 127.0.0.1:$TP -j 2 get m1.bin m2.bin m3.bin > "$RUN/get_j1.log" 2>&1 &
PJ=$!
max_thr=0
while kill -0 $PJ 2>/dev/null; do
    t=$(awk '/^Threads:/ {print $2}' /proc/$PJ/status 2>/dev/null)
    [ -n "$t" ] && [ "$t" -gt "$max_thr" ] && max_thr=$t
    sleep 0.05
done
wait $PJ; rc_j=$?
all_ok=yes
for m in m1 m2 m3; do cmp -s "$RUN/s17/$m.bin" "$RUN/j1/$m.bin" || all_ok=no; done
# одновременность: все три загрузки начались раньше, чем закончилась первая,
# и у каждой был прогресс строго между 0 и 100%
last_start=$(grep -n "раунд 1," "$RUN/get_j1.log" | tail -1 | cut -d: -f1)
first_done=$(grep -n "Готово:" "$RUN/get_j1.log" | head -1 | cut -d: -f1)
mid=0
for m in m1 m2 m3; do
    grep "Прогресс $m.bin:" "$RUN/get_j1.log" | LC_ALL=C awk '{ for (i = 1; i <= NF; i++) if ($i ~ /%$/) { v = $i + 0; if (v > 0 && v < 100) f = 1 } } END { exit !f }' && mid=$((mid + 1))
done
"$PEER" -d "$RUN/j2" -t 127.0.0.1:$TP -j 1 get m1.bin m2.bin > "$RUN/get_j2.log" 2>&1; rc_j2=$?
if [ $rc_j -eq 0 ] && [ $all_ok = yes ] && [ "${last_start:-99}" -lt "${first_done:-0}" ] && [ $mid -eq 3 ] &&
   [ "$max_thr" -le $((2 + 3 + 3)) ] && [ $rc_j2 -eq 0 ] && cmp -s "$RUN/s17/m2.bin" "$RUN/j2/m2.bin"; then
    ok "М3.5 три файла одновременно на пуле -j 2 (6 соединений), потоков максимум $max_thr; -j 1 не зависает"
else
    fail "М3.5 пул: rc=$rc_j, файлы $all_ok, одновременно ${mid}/3, потоков $max_thr, -j 1: rc=$rc_j2 (см. get_j1.log)"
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