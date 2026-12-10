package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/LuCh-Ans/template/internal/config"
	"github.com/LuCh-Ans/template/internal/consumer/tripcommands"
	"github.com/LuCh-Ans/template/internal/gateway/tripevents"
	grpcapi "github.com/LuCh-Ans/template/internal/grpc"
	addpositiongrpc "github.com/LuCh-Ans/template/internal/grpc/trip/addposition"
	creategrpc "github.com/LuCh-Ans/template/internal/grpc/trip/create"
	finishgrpc "github.com/LuCh-Ans/template/internal/grpc/trip/finish"
	getgrpc "github.com/LuCh-Ans/template/internal/grpc/trip/get"
	listpositionsgrpc "github.com/LuCh-Ans/template/internal/grpc/trip/listpositions"
	watchpositionsgrpc "github.com/LuCh-Ans/template/internal/grpc/trip/watchpositions"
	httpapi "github.com/LuCh-Ans/template/internal/http"
	"github.com/LuCh-Ans/template/internal/http/response"
	createhttp "github.com/LuCh-Ans/template/internal/http/trip/create"
	finishhttp "github.com/LuCh-Ans/template/internal/http/trip/finish"
	gethttp "github.com/LuCh-Ans/template/internal/http/trip/get"
	positionshttp "github.com/LuCh-Ans/template/internal/http/trip/positions"
	"github.com/LuCh-Ans/template/internal/infra/kafka"
	"github.com/LuCh-Ans/template/internal/infra/postgres"
	"github.com/LuCh-Ans/template/internal/infra/postgres/transaction"
	"github.com/LuCh-Ans/template/internal/infra/telemetry"
	triprepo "github.com/LuCh-Ans/template/internal/repository/trip"
	positionstreams "github.com/LuCh-Ans/template/internal/stream/positions"
	"github.com/LuCh-Ans/template/internal/usecase/trip/create"
	"github.com/LuCh-Ans/template/internal/usecase/trip/finish"
	"github.com/LuCh-Ans/template/internal/usecase/trip/get"
	"github.com/LuCh-Ans/template/internal/usecase/trip/listpositions"
	"github.com/LuCh-Ans/template/internal/usecase/trip/saveposition"
	"github.com/LuCh-Ans/template/internal/usecase/trip/watchpositions"
	"github.com/LuCh-Ans/template/internal/worker/positions"
)

type Container struct {
	Server            *http.Server
	GRPCServer        *grpcapi.Server
	Logger            *slog.Logger
	pool              *pgxpool.Pool
	shutdownTelemetry func(context.Context) error
	tripMetrics       *telemetry.TripMetrics
	positionRunner    *positions.Runner
	positionPool      *positions.Pool
	pushClient        positionPushClient
	eventProducer     *kafka.Producer
	commandConsumer   *kafka.Consumer
	positionStreams   *positionstreams.Hub
}

func New(ctx context.Context, cfg config.Config) (_ *Container, err error) {
	logger := telemetry.NewLogger(
		os.Stdout,
		cfg.LogLevel,
		cfg.Telemetry.ServiceName,
	)

	// SDK должен существовать до создания пула и инструментов.
	shutdownTelemetry, err := telemetry.Setup(ctx, cfg.Telemetry, logger)
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry: %w", err)
	}

	app := &Container{
		Logger:            logger,
		shutdownTelemetry: shutdownTelemetry,
	}

	// При ошибке сборки закрываем всё, что успели создать
	defer func() {
		if err == nil {
			return
		}

		cleanupCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			cfg.ShutdownTimeout,
		)
		defer cancel()

		err = errors.Join(err, app.Close(cleanupCtx))
	}()

	pool, err := postgres.NewPool(ctx, cfg.DB)
	if err != nil {
		return nil, fmt.Errorf("initialize postgres: %w", err)
	}
	app.pool = pool
	logger.Info("connected to database")

	txManager := transaction.NewTxManager(pool, cfg.DB.QueryTimeout)
	tripRepo := triprepo.NewTripRepository(txManager, cfg.DB.QueryTimeout)

	tripMetrics, err := telemetry.NewTripMetrics(tripRepo)
	if err != nil {
		return nil, fmt.Errorf("initialize trip metrics: %w", err)
	}
	app.tripMetrics = tripMetrics
	producer, err := kafka.NewProducer(cfg.Kafka)
	if err != nil {
		return nil, fmt.Errorf("initialize Kafka producer: %w", err)
	}
	app.eventProducer = producer
	events, err := tripevents.New(producer, cfg.Kafka.EventsTopic)
	if err != nil {
		return nil, fmt.Errorf("initialize event publisher: %w", err)
	}

	createTrip := create.New(
		logger,
		tripMetrics,
		txManager,
		tripRepo,
		cfg.IdempotencyTTL,
		time.Now,
	)
	commandHandler, err := tripcommands.New(createTrip, producer, cfg.Consumer.DLQTopic, logger, cfg.Consumer.ProcessingTimeout)
	if err != nil {
		return nil, fmt.Errorf("initialize command handler: %w", err)
	}
	app.commandConsumer, err = kafka.NewConsumer(cfg.Kafka, cfg.Consumer, commandHandler, logger)
	if err != nil {
		return nil, fmt.Errorf("initialize command consumer: %w", err)
	}
	streams, err := positionstreams.New(cfg.WatchPositions.BufferSize)
	if err != nil {
		return nil, fmt.Errorf("initialize position streams: %w", err)
	}
	app.positionStreams = streams
	watchHandler, err := watchpositionsgrpc.New(watchpositions.New(tripRepo, streams), cfg.WatchPositions.SendTimeout)
	if err != nil {
		return nil, fmt.Errorf("initialize position watcher: %w", err)
	}
	getTrip := get.New(tripRepo)
	finishTrip := finish.New(
		logger,
		tripMetrics,
		txManager,
		tripRepo,
		events,
		streams,
		time.Now,
	)

	responses := response.New(logger)

	createHandler := createhttp.New(createTrip, responses)
	getHandler := gethttp.New(getTrip, responses)
	finishHandler := finishhttp.New(finishTrip, responses)
	positionQueue, err := positions.NewQueue(cfg.Positions.QueueSize)
	if err != nil {
		return nil, fmt.Errorf("initialize position queue: %w", err)
	}
	pushClient, err := newPushClient(cfg.Push)
	if err != nil {
		return nil, fmt.Errorf("initialize push gateway: %w", err)
	}
	app.pushClient = pushClient
	positionPool, err := positions.NewPool(positionQueue, pushClient, cfg.Positions.Workers, cfg.Push.RequestTimeout, logger)
	if err != nil {
		return nil, fmt.Errorf("initialize position worker pool: %w", err)
	}
	app.positionPool = positionPool
	positionScanner, err := positions.NewScanner(tripRepo, positionQueue, cfg.Positions.StaleAfter, cfg.Positions.ScanBatchSize, logger)
	if err != nil {
		return nil, fmt.Errorf("initialize position scanner: %w", err)
	}
	app.positionRunner = positions.NewRunner(positionScanner, positionPool, positions.NewTicker(cfg.Positions.CheckInterval))
	savePosition := saveposition.New(txManager, tripRepo, positionQueue, tripMetrics, streams, time.Now)
	listPositions := listpositions.New(tripRepo)
	positionsHandler := positionshttp.New(savePosition, listPositions, responses)

	handler := httpapi.NewHandler(
		pool,
		createHandler,
		getHandler,
		finishHandler,
		positionsHandler,
		responses,
		logger,
		cfg.DB.QueryTimeout,
	)

	router, err := httpapi.NewRouter(handler)
	if err != nil {
		return nil, err
	}

	app.Server = &http.Server{
		Addr:              cfg.HTTP.Addr,
		Handler:           router,
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		IdleTimeout:       cfg.HTTP.IdleTimeout,
	}
	app.GRPCServer, err = grpcapi.New(grpcapi.Handlers{
		Create: creategrpc.New(createTrip), Get: getgrpc.New(getTrip), Finish: finishgrpc.New(finishTrip),
		AddPosition: addpositiongrpc.New(savePosition), ListPositions: listpositionsgrpc.New(listPositions),
		WatchPositions: watchHandler,
	}, logger)
	if err != nil {
		return nil, err
	}

	return app, nil
}

// Start вызывается после успешной сборки контейнера с контекстом приложения.
func (c *Container) Start(ctx context.Context) error {
	if err := c.positionRunner.Start(ctx); err != nil {
		return err
	}
	return c.commandConsumer.Start(ctx)
}

func (c *Container) Close(ctx context.Context) error {
	var err error
	if c.GRPCServer != nil {
		err = c.GRPCServer.Shutdown(ctx)
	}
	if c.positionStreams != nil {
		c.positionStreams.Close()
	}
	// main уже завершил входящие HTTP-запросы. Только теперь останавливаем сканер
	// и дорабатываем очередь в оставшееся время общего SHUTDOWN_TIMEOUT
	var background sync.WaitGroup
	stopErrors := make(chan error, 2)
	if c.positionRunner != nil {
		background.Go(func() { stopErrors <- c.positionRunner.Stop(ctx) })
	}
	if c.commandConsumer != nil {
		background.Go(func() { stopErrors <- c.commandConsumer.Stop(ctx) })
	}
	background.Wait()
	close(stopErrors)
	for stopErr := range stopErrors {
		err = errors.Join(err, stopErr)
	}
	if c.pushClient != nil {
		c.pushClient.Close()
	}
	if c.eventProducer != nil {
		err = errors.Join(err, c.eventProducer.Close(ctx))
	}
	// Финальный сбор gauge обращается к PostgreSQL
	err = errors.Join(err, c.shutdownTelemetry(ctx))
	if c.positionPool != nil {
		err = errors.Join(err, c.positionPool.Close())
	}

	if c.tripMetrics != nil {
		err = errors.Join(err, c.tripMetrics.Close())
	}

	if c.pool != nil {
		c.pool.Close()
	}

	return err
}
