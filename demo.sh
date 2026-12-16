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
    (cd "$RUN/$1" && exec "$PEER" seed "$2" "$3" 127.0.0.1 $TP > "$RUN/seed_$1_$3.log" 2>&1) &
    LAST=$!
    PIDS="$PIDS $LAST"
    wait_port "$3"
}

# get <папка> <файл> <порт> - скачать (порт 0 - только скачать). Журнал в get_<папка>.log
get() {
    (cd "$RUN/$1" && exec "$PEER" get "$2" "$3" 127.0.0.1 $TP > "$RUN/get_$1.log" 2>&1)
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
mkdir -p "$RUN"/{s1,s2,s3,c1,c2,c3,c4,c5}
head -c 1000000  /dev/urandom > "$RUN/s1/f.bin"        # 62 куска, последний неполный
cp "$RUN/s1/f.bin" "$RUN/s2/"
: > "$RUN/s1/empty.bin"                                 # 0 байт
head -c 40000    /dev/urandom > "$RUN/s1/odd.bin"       # не кратен 16384
head -c 100000   /dev/urandom > "$RUN/s3/bad.bin"       # его испортим в сценарии 7
# Файл побольше для сценария 4 (3052 куска)
head -c 50000000 /dev/urandom > "$RUN/s1/big.bin"
cp "$RUN/s1/big.bin" "$RUN/s2/"

"$TRACKER" $TP > "$RUN/tracker.log" 2>&1 &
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
(cd "$RUN/c2" && exec "$PEER" get f.bin 7903 127.0.0.1 $TP > "$RUN/get_c2.log" 2>&1) &
C2=$!
PIDS="$PIDS $C2"
wait_port 7903
n=$(grep -c "получено кусков" "$RUN/get_c2.log")
if [ "$n" -eq 2 ] && cmp -s "$RUN/s1/f.bin" "$RUN/c2/f.bin"; then
    ok "куски пришли от обоих: $(grep 'получено кусков' "$RUN/get_c2.log" | tr -s ' ' | tr '\n' ';')"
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
(cd "$RUN/c4" && exec "$PEER" get big.bin 0 127.0.0.1 $TP > "$RUN/get_c4.log" 2>&1) &
C4=$!
# На быстрой машине файл скачается раньше, чем мы успеем убить раздающего,
# поэтому делаем так: ждём первые куски от 7904, "замораживаем" качающего
# (SIGSTOP), убиваем раздающего и "размораживаем" качающего (SIGCONT).
# Так сбой гарантированно случается посреди загрузки на любой машине.
for _ in $(seq 1 500); do
    grep -q "от 127.0.0.1:7904" "$RUN/get_c4.log" 2>/dev/null && break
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
if (cd "$RUN/c5" && "$PEER" get nope.bin 0 127.0.0.1 $TP 2>&1 | grep -q NOFILE); then
    ok "GET несуществующего файла -> NOFILE"
else
    fail "GET несуществующего файла не дал NOFILE"
fi

# ------------------------------------------------------------------ сценарий 7
echo "Сценарий 7. Раздающий отдаёт испорченные данные"
seed s3 bad.bin 7908                     # трекер запомнил правильный хеш...
printf 'XXXX' | dd of="$RUN/s3/bad.bin" bs=1 seek=50000 conv=notrunc 2>/dev/null   # ...а файл испортили
if ! get c5 bad.bin 0 && grep -q "Хеш не совпал" "$RUN/get_c5.log" &&
   [ ! -e "$RUN/c5/bad.bin" ] && [ ! -e "$RUN/c5/bad.bin.part" ]; then
    ok "хеш не совпал, файл отброшен"
else
    fail "испорченный файл не отброшен (см. get_c5.log)"
fi

# ------------------------------------------------------------------ сценарий 8
echo "Сценарий 8. 20 одновременных клиентов на трекере и на пире"
cpids=""
for i in $(seq 1 20); do
    mkdir -p "$RUN/m$i"
    (cd "$RUN/m$i" && exec "$PEER" get odd.bin 0 127.0.0.1 $TP > "$RUN/m$i/get.log" 2>&1) &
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

# ------------------------------------------------------------------ итог
echo
echo "Итого: пройдено $PASS, не пройдено $FAIL. Журналы: $RUN"
[ $FAIL -eq 0 ]
