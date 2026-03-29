package main

import (
	"sort"
	"strconv"
	"strings"
	"sync"
)

// ExecutePipeline запускает универсальный для всех типов конвейер
// обработки задач.
func ExecutePipeline(jobs ...job) {
	in := make(chan interface{})
	out := make(chan interface{})
	wg := &sync.WaitGroup{}
	wg.Add(len(jobs))
	for _, j := range jobs {
		go func(j job, in, out chan interface{}) {
			defer wg.Done()
			j(in, out)
			close(out)
		}(j, in, out)
		in = out // вход предыдущей джобы становится входом для следующей
		out = make(chan interface{})
	}
	wg.Wait()
}

// SingleHash считает хэш для каждого входа.
func SingleHash(in, out chan interface{}) {
	wG := &sync.WaitGroup{}
	mu := &sync.Mutex{} // замок для недопущения перегрева на секунду
	for interfaceData := range in {
		wG.Add(1)
		go func(interfaceData interface{}) {
			defer wG.Done()
			intData := interfaceData.(int)
			data := strconv.Itoa(intData)

			wg := &sync.WaitGroup{}
			wg.Add(2)
			var res1, res2 string
			go func() {
				defer wg.Done()
				res1 = DataSignerCrc32(data)
			}()

			go func() {
				defer wg.Done()
				mu.Lock()
				md5Res := DataSignerMd5(data)
				mu.Unlock()
				res2 = DataSignerCrc32(md5Res)
			}()
			wg.Wait()

			out <- res1 + "~" + res2
		}(interfaceData)
	}
	wG.Wait()
}

// MultiHash перехешировывает хэши для каждого входа.
func MultiHash(in, out chan interface{}) {
	wG := &sync.WaitGroup{}
	for interfaceData := range in {
		wG.Add(1)
		go func(interfaceData interface{}) {
			defer wG.Done()
			data := interfaceData.(string)

			dataArray := [6]string{}
			wg := &sync.WaitGroup{}
			wg.Add(len(dataArray))
			for i := range dataArray {
				go func(i int) {
					defer wg.Done()
					dataArray[i] = DataSignerCrc32(strconv.Itoa(i) + data)
				}(i)
			}
			wg.Wait()

			res := strings.Join(dataArray[:], "")
			out <- res
		}(interfaceData)
	}
	wG.Wait()
}

// CombineResults лексикографически сортирует хэши и собирает их
// в одну строчку через нижнее подчеркивание.
func CombineResults(in, out chan interface{}) {
	var resSlice []string
	for interfaceData := range in {
		resSlice = append(resSlice, interfaceData.(string))
	}

	sort.Strings(resSlice)

	res := strings.Join(resSlice, "_")
	out <- res
}
