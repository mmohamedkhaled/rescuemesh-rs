until grep -q "study done" /root/rm/results/study/study.log; do sleep 15; done
cd /root/rm
echo "problems: $(grep -c 'not ready\|RUN FAILED\|already in use' results/study/study.log)"
python3 tools/study_summ.py results/study | sed -n '/== skew/,$p'
