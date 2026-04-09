package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// ==================== Задача 1: Счётчик просмотров ====================
type Counter struct {
	mu    sync.Mutex
	value int
}

func (c *Counter) Increment() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.value++
}

func (c *Counter) Value() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.value
}

func task1() {
	fmt.Println("Задача 1: Счётчик просмотров")
	counter := &Counter{}
	var wg sync.WaitGroup

	// Запускаем 100 горутин, каждая увеличивает счётчик 10 раз
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				counter.Increment()
			}
		}()
	}

	wg.Wait()
	fmt.Printf("Итоговое значение счётчика: %d (ожидалось 1000)\n", counter.Value())
}

// ==================== Задача 2: Кэш с RWMutex ====================
type Cache struct {
	mu   sync.RWMutex
	data map[string]string
}

func NewCache() *Cache {
	return &Cache{
		data: make(map[string]string),
	}
}

func (c *Cache) Get(key string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	val, ok := c.data[key]
	return val, ok
}

func (c *Cache) Set(key, value string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[key] = value
	fmt.Printf("Кэш обновлён: %s = %s\n", key, value)
}

func (c *Cache) Update(key, value string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Имитация долгого обновления
	time.Sleep(100 * time.Millisecond)
	c.data[key] = value
	fmt.Printf("Кэш пересобран: %s = %s\n", key, value)
}

func task2() {
	fmt.Println("\nЗадача 2: Кэш с RWMutex")
	cache := NewCache()
	cache.Set("user:1", "Alice")
	cache.Set("user:2", "Bob")

	var wg sync.WaitGroup

	// Читатели (могут работать параллельно)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				if val, ok := cache.Get("user:1"); ok {
					fmt.Printf("Читатель %d: user:1 = %s\n", id, val)
				}
				time.Sleep(10 * time.Millisecond)
			}
		}(i)
	}

	// Писатель (заблокирует читателей на время обновления)
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(50 * time.Millisecond)
		cache.Update("user:1", "Alicia")
	}()

	wg.Wait()
}

// ==================== Задача 3: Потокобезопасная очередь ====================
type Queue struct {
	mu    sync.Mutex
	items []interface{}
}

func NewQueue() *Queue {
	return &Queue{
		items: make([]interface{}, 0),
	}
}

func (q *Queue) Push(item interface{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items = append(q.items, item)
}

func (q *Queue) Pop() (interface{}, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return nil, false
	}
	item := q.items[0]
	q.items = q.items[1:]
	return item, true
}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

func task3() {
	fmt.Println("\nЗадача 3: Потокобезопасная очередь")
	queue := NewQueue()
	var wg sync.WaitGroup

	// Продюсеры
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(producerID int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				item := fmt.Sprintf("Задача от %d-%d", producerID, j)
				queue.Push(item)
				fmt.Printf("Добавлено: %s\n", item)
				time.Sleep(10 * time.Millisecond)
			}
		}(i)
	}

	// Консюмеры
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(consumerID int) {
			defer wg.Done()
			for {
				if item, ok := queue.Pop(); ok {
					fmt.Printf("Обработчик %d взял: %v\n", consumerID, item)
				} else {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
		}(i)
	}

	wg.Wait()
	fmt.Printf("Осталось в очереди: %d\n", queue.Len())
}

// ==================== Задача 4: Подсчёт голосов ====================
type VoteCounter struct {
	mu    sync.Mutex
	votes map[string]int
	total int
}

func NewVoteCounter() *VoteCounter {
	return &VoteCounter{
		votes: make(map[string]int),
	}
}

func (vc *VoteCounter) AddVote(candidate string) {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	vc.votes[candidate]++
	vc.total++
}

func (vc *VoteCounter) GetResults() map[string]int {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	result := make(map[string]int)
	for k, v := range vc.votes {
		result[k] = v
	}
	return result
}

func task4() {
	fmt.Println("\nЗадача 4: Подсчёт голосов")
	vc := NewVoteCounter()
	candidates := []string{"Анна", "Борис", "Виктор"}
	var wg sync.WaitGroup

	// Генерация голосов
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			vote := candidates[rand.Intn(len(candidates))]
			vc.AddVote(vote)
		}()
	}

	wg.Wait()
	results := vc.GetResults()
	fmt.Println("Результаты голосования:")
	for candidate, count := range results {
		fmt.Printf("  %s: %d голосов\n", candidate, count)
	}
}

// ==================== Задача 5: Кэш с TTL ====================
type CacheItem struct {
	value      interface{}
	createdAt  time.Time
	lastAccess time.Time
}

type TTLCache struct {
	mu           sync.RWMutex
	items        map[string]*CacheItem
	ttl          time.Duration
	updateOnRead bool
}

func NewTTLCache(ttl time.Duration, updateOnRead bool) *TTLCache {
	cache := &TTLCache{
		items:        make(map[string]*CacheItem),
		ttl:          ttl,
		updateOnRead: updateOnRead,
	}
	// Запускаем горутину для очистки
	go cache.cleanup()
	return cache
}

func (c *TTLCache) Set(key string, value interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	c.items[key] = &CacheItem{
		value:      value,
		createdAt:  now,
		lastAccess: now,
	}
}

func (c *TTLCache) Get(key string) (interface{}, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	item, exists := c.items[key]
	if !exists {
		return nil, false
	}

	// Проверка на устаревание
	if time.Since(item.createdAt) > c.ttl {
		delete(c.items, key)
		return nil, false
	}

	if c.updateOnRead {
		item.lastAccess = time.Now()
	}
	return item.value, true
}

func (c *TTLCache) cleanup() {
	ticker := time.NewTicker(1 * time.Second)
	for range ticker.C {
		c.mu.Lock()
		now := time.Now()
		for key, item := range c.items {
			if now.Sub(item.createdAt) > c.ttl {
				delete(c.items, key)
			}
		}
		c.mu.Unlock()
	}
}

func task5() {
	fmt.Println("\nЗадача 5: Кэш с TTL")

	// Версия 1: чтение не обновляет
	cache1 := NewTTLCache(2*time.Second, false)
	cache1.Set("key1", "value1")
	fmt.Println("Версия 1 (чтение не обновляет):")
	fmt.Printf("  Get key1: %v\n", mustGet(cache1, "key1"))
	time.Sleep(1 * time.Second)
	fmt.Printf("  Get key1: %v\n", mustGet(cache1, "key1"))
	time.Sleep(2 * time.Second)
	fmt.Printf("  Get key1 после TTL: %v\n", mustGet(cache1, "key1"))

	// Версия 2: чтение обновляет
	cache2 := NewTTLCache(2*time.Second, true)
	cache2.Set("key2", "value2")
	fmt.Println("\nВерсия 2 (чтение обновляет):")
	fmt.Printf("  Get key2: %v\n", mustGet(cache2, "key2"))
	time.Sleep(1 * time.Second)
	fmt.Printf("  Get key2: %v\n", mustGet(cache2, "key2"))
	time.Sleep(2 * time.Second)
	fmt.Printf("  Get key2 после чтения: %v\n", mustGet(cache2, "key2"))
}

func mustGet(cache *TTLCache, key string) interface{} {
	val, ok := cache.Get(key)
	if !ok {
		return nil
	}
	return val
}

// ==================== Задача 6: Потокобезопасный логгер ====================
type Logger struct {
	mu sync.Mutex
}

func (l *Logger) Log(msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Printf("[%s] %s\n", time.Now().Format("15:04:05.000"), msg)
}

func task6() {
	fmt.Println("\nЗадача 6: Потокобезопасный логгер")
	logger := &Logger{}
	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				logger.Log(fmt.Sprintf("Сообщение от горутины %d: %d", id, j))
				time.Sleep(10 * time.Millisecond)
			}
		}(i)
	}

	wg.Wait()
}

// ==================== Задача 7: Учёт товаров ====================
type Inventory struct {
	mu    sync.Mutex
	items map[string]int
}

func NewInventory() *Inventory {
	return &Inventory{
		items: make(map[string]int),
	}
}

func (inv *Inventory) Add(product string, quantity int) {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	inv.items[product] += quantity
	fmt.Printf("+ Поступление: %s x%d (всего: %d)\n", product, quantity, inv.items[product])
}

func (inv *Inventory) Sell(product string, quantity int) bool {
	inv.mu.Lock()
	defer inv.mu.Unlock()

	if inv.items[product] >= quantity {
		inv.items[product] -= quantity
		fmt.Printf("- Продажа: %s x%d (осталось: %d)\n", product, quantity, inv.items[product])
		return true
	}
	fmt.Printf("! Недостаточно товара: %s (нужно %d, есть %d)\n", product, quantity, inv.items[product])
	return false
}

func (inv *Inventory) Get(product string) int {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	return inv.items[product]
}

func task7() {
	fmt.Println("\nЗадача 7: Учёт товаров")
	inv := NewInventory()
	var wg sync.WaitGroup

	// Поступления
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			inv.Add("ноутбук", 2)
			time.Sleep(20 * time.Millisecond)
		}()
	}

	// Продажи
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			inv.Sell("ноутбук", 1)
			time.Sleep(15 * time.Millisecond)
		}()
	}

	wg.Wait()
	fmt.Printf("Итоговое количество ноутбуков: %d\n", inv.Get("ноутбук"))
}

// ==================== Задача 8: Пул воркеров ====================
type Task struct {
	ID   int
	Data int
}

type Result struct {
	TaskID int
	Square int
}

func task8() {
	fmt.Println("\nЗадача 8: Пул воркеров")
	const numWorkers = 3
	const numTasks = 20

	tasks := make(chan Task, numTasks)
	results := make(chan Result, numTasks)

	// Результаты с мьютексом для агрегации
	var mu sync.Mutex
	var stats struct {
		processed int
		sum       int
	}

	var wg sync.WaitGroup

	// Воркеры
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for task := range tasks {
				// Обработка задачи
				result := task.Data * task.Data
				results <- Result{TaskID: task.ID, Square: result}

				// Агрегация статистики
				mu.Lock()
				stats.processed++
				stats.sum += result
				mu.Unlock()

				fmt.Printf("Воркер %d: задача %d (%d^2 = %d)\n", workerID, task.ID, task.Data, result)
				time.Sleep(20 * time.Millisecond)
			}
		}(w)
	}

	// Продюсеры
	for i := 0; i < numTasks; i++ {
		tasks <- Task{ID: i, Data: i + 1}
	}
	close(tasks)

	// Ждём завершения воркеров
	wg.Wait()
	close(results)

	// Вывод статистики
	fmt.Printf("Всего обработано задач: %d, сумма квадратов: %d\n", stats.processed, stats.sum)
}

// ==================== Задача 9: Сбор метрик ====================
type Metrics struct {
	mu           sync.RWMutex
	successCount int
	errorCount   int
	totalTime    time.Duration
	minTime      time.Duration
	maxTime      time.Duration
}

func NewMetrics() *Metrics {
	return &Metrics{
		minTime: time.Duration(1<<63 - 1),
	}
}

func (m *Metrics) RecordSuccess(duration time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.successCount++
	m.totalTime += duration
	if duration < m.minTime {
		m.minTime = duration
	}
	if duration > m.maxTime {
		m.maxTime = duration
	}
}

func (m *Metrics) RecordError() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.errorCount++
}

func (m *Metrics) Report() {
	m.mu.RLock()
	defer m.mu.RUnlock()

	avgTime := time.Duration(0)
	if m.successCount > 0 {
		avgTime = m.totalTime / time.Duration(m.successCount)
	}

	fmt.Println("\n=== ОТЧЁТ ПО МЕТРИКАМ ===")
	fmt.Printf("Успешных запросов: %d\n", m.successCount)
	fmt.Printf("Ошибочных запросов: %d\n", m.errorCount)
	fmt.Printf("Всего запросов: %d\n", m.successCount+m.errorCount)
	fmt.Printf("Среднее время ответа: %v\n", avgTime)
	fmt.Printf("Минимальное время: %v\n", m.minTime)
	fmt.Printf("Максимальное время: %v\n", m.maxTime)
	fmt.Println("=========================")
}

func task9() {
	fmt.Println("\nЗадача 9: Сбор метрик")
	metrics := NewMetrics()
	var wg sync.WaitGroup

	// Симуляция запросов
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			duration := time.Duration(rand.Intn(200)) * time.Millisecond
			time.Sleep(duration)

			if rand.Float32() < 0.8 { // 80% успешных
				metrics.RecordSuccess(duration)
			} else {
				metrics.RecordError()
			}
		}()
	}

	wg.Wait()
	metrics.Report()
}

// ==================== Задача 10: Конвейер с обработкой ошибок ====================
type PipelineError struct {
	Stage string
	Err   error
}

func (e PipelineError) Error() string {
	return fmt.Sprintf("ошибка на этапе %s: %v", e.Stage, e.Err)
}

func task10() {
	fmt.Println("\nЗадача 10: Конвейер с обработкой ошибок")

	var errorMu sync.Mutex
	var errors []error

	// Функция для сбора ошибок
	collectError := func(stage string, err error) {
		errorMu.Lock()
		defer errorMu.Unlock()
		errors = append(errors, PipelineError{Stage: stage, Err: err})
	}

	// Стадия 1: генерация чисел
	stage1 := make(chan int, 10)
	go func() {
		defer close(stage1)
		for i := 1; i <= 20; i++ {
			stage1 <- i
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// Стадия 2: умножение на 2 (может генерировать ошибки)
	stage2 := make(chan int, 10)
	go func() {
		defer close(stage2)
		for num := range stage1 {
			if num == 13 {
				collectError("умножение", fmt.Errorf("число 13 - несчастливое"))
				continue
			}
			stage2 <- num * 2
		}
	}()

	// Стадия 3: фильтрация чётных чисел
	stage3 := make(chan int, 10)
	go func() {
		defer close(stage3)
		for num := range stage2 {
			if num%2 != 0 {
				collectError("фильтрация", fmt.Errorf("число %d нечётное", num))
				continue
			}
			stage3 <- num
		}
	}()

	// Сбор результатов
	results := make([]int, 0)
	for result := range stage3 {
		results = append(results, result)
		fmt.Printf("Результат: %d\n", result)
	}

	fmt.Printf("\nОбработано результатов: %d\n", len(results))
	fmt.Printf("Ошибок собрано: %d\n", len(errors))
	for _, err := range errors {
		fmt.Printf("  %v\n", err)
	}
}

// ==================== Задача 11: Бронирование мест ====================
type Cinema struct {
	mu       sync.Mutex
	seats    [38]bool
	bookings map[int]string
}

func NewCinema() *Cinema {
	return &Cinema{
		bookings: make(map[int]string),
	}
}

func (c *Cinema) Book(seatNumber int, userName string) bool {
	if seatNumber < 1 || seatNumber > 38 {
		fmt.Printf("❌ %s: место %d не существует\n", userName, seatNumber)
		return false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.seats[seatNumber-1] {
		fmt.Printf("❌ %s: место %d уже занято\n", userName, seatNumber)
		return false
	}

	c.seats[seatNumber-1] = true
	c.bookings[seatNumber] = userName
	fmt.Printf("✅ %s: успешно забронировал место %d\n", userName, seatNumber)
	return true
}

func (c *Cinema) Cancel(seatNumber int, userName string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.seats[seatNumber-1] {
		fmt.Printf("⚠️  %s: место %d не забронировано\n", userName, seatNumber)
		return false
	}

	if c.bookings[seatNumber] != userName {
		fmt.Printf("⚠️  %s: место %d забронировано другим пользователем\n", userName, seatNumber)
		return false
	}

	c.seats[seatNumber-1] = false
	delete(c.bookings, seatNumber)
	fmt.Printf("🔄 %s: отменил бронь места %d\n", userName, seatNumber)
	return true
}

func (c *Cinema) GetFreeSeats() []int {
	c.mu.Lock()
	defer c.mu.Unlock()

	free := make([]int, 0)
	for i, taken := range c.seats {
		if !taken {
			free = append(free, i+1)
		}
	}
	return free
}

func (c *Cinema) PrintStatus() {
	c.mu.Lock()
	defer c.mu.Unlock()

	fmt.Println("\n=== СТАТУС ЗАЛА ===")
	for i := 0; i < 38; i++ {
		if c.seats[i] {
			fmt.Print("🟥 ")
		} else {
			fmt.Print("🟩 ")
		}
		if (i+1)%10 == 0 {
			fmt.Println()
		}
	}
	fmt.Printf("Свободных мест: %d\n", 38-len(c.bookings))
	fmt.Println("==================")
}

func task11() {
	fmt.Println("\nЗадача 11: Бронирование мест в кинотеатре")
	cinema := NewCinema()
	var wg sync.WaitGroup

	users := []string{"Анна", "Борис", "Виктор", "Дарья", "Егор"}

	// Параллельное бронирование
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			user := users[rand.Intn(len(users))]
			seat := rand.Intn(38) + 1
			cinema.Book(seat, user)
			time.Sleep(10 * time.Millisecond)
		}(i)
	}

	wg.Wait()
	cinema.PrintStatus()

	// Попытка повторного бронирования уже занятого места
	fmt.Println("\nПопытка повторного бронирования...")
	cinema.Book(1, "Анна")
	cinema.Book(1, "Борис")

	cinema.PrintStatus()
}

// ==================== Main ====================
func main() {
	rand.Seed(time.Now().UnixNano())

	task1()
	task2()
	task3()
	task4()
	task5()
	task6()
	task7()
	task8()
	task9()
	task10()
	task11()
}
