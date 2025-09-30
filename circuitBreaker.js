const redisClient = require("redis");
/*
A service client should invoke a remote service via a proxy that functions in a similar fashion to an electrical circuit breaker.
When the number of consecutive failures crosses a threshold, the circuit breaker trips, and for the duration of a timeout period all attempts to invoke the remote service will fail immediately.
After the timeout expires the circuit breaker allows a limited number of test requests to pass through.
If those requests succeed the circuit breaker resumes normal operation.
Otherwise, if there is a failure the timeout period begins again.
*/

const WINDOW_DATA_KEY = "windowData";
// {currState: string, lastState: string, numberOfReq: number, failureCount: number, windowEndTime: number}

class CircuitBreaker {
  #states = {
    OPEN: "open",
    CLOSED: "closed",
    HALFOPEN: "half open",
  };

  execute;
  #successRateInHalfOpenRequired = 0.5;
  #minNumberOfReqInHalfOpen = 10;
  #timeOutInSeconds = 5;
  #serviceName;
  #closedStateWindowTimeoutInSeconds = 5 * 60;
  #percentageOfFailuresAllowedInClosedState = 0.5;

  constructor(executeFunction, service) {
    this.execute = executeFunction;
    this.#serviceName = service;
  }

  #windowDataKey = `${WINDOW_DATA_KEY}_${this.#serviceName}`;

  async executeFunction(...args) {
    if (typeof executeFunction !== "function") {
      return "Invalid function";
    }

    let windowData = await redisClient.hGetAll(this.#windowDataKey);
    if (Object.keys(windowData).length > 0) {
      windowData.numberOfReq = Number(windowData.numberOfReq);
      windowData.failureCount = Number(windowData.failureCount);
      windowData.windowEndTime = Number(windowData.windowEndTime);
    }
    if (!windowData) {
      windowData = {
        currState: this.#states.CLOSED,
        lastState: this.#states.CLOSED,
        numberOfReq: 0,
        failureCount: 0,
        windowEndTime:
          Date.now() + this.#closedStateWindowTimeoutInSeconds * 1000,
      };
      await redisClient.hSet(this.#windowDataKey, windowData);
    }

    const isWindowExpired = windowData.windowEndTime <= Date.now();

    if (windowData.currState === this.#states.CLOSED) {
      let res = await this.execute(...args);

      if (res.success) {
        if (isWindowExpired) {
          windowData = {
            currState: this.#states.CLOSED,
            lastState: this.#states.CLOSED,
            numberOfReq: 0,
            failureCount: 0,
            windowEndTime:
              Date.now() + this.#closedStateWindowTimeoutInSeconds * 1000,
          };
          await redisClient.hSet(this.#windowDataKey, windowData);
        } else {
          await redisClient.hIncrBy(this.#windowDataKey, "numberOfReq", 1);
          return res;
        }
        return res;
      } else {
        if (isWindowExpired) {
          windowData = {
            currState: this.#states.CLOSED,
            lastState: this.#states.CLOSED,
            numberOfReq: 1,
            failureCount: 1,
            windowEndTime:
              Date.now() + this.#closedStateWindowTimeoutInSeconds * 1000,
          };
          await redisClient.hSet(this.#windowDataKey, windowData);
          return res;
        } else {
          const failureExceeded =
            windowData.failureCount / windowData.numberOfReq >
            this.#percentageOfFailuresAllowedInClosedState;
          if (failureExceeded) {
            windowData = {
              currState: this.#states.OPEN,
              lastState: this.#states.CLOSED,
              numberOfReq: 0,
              failureCount: 0,
              windowEndTime: Date.now() + this.#timeOutInSeconds * 1000,
            };
            console.log("Circuit transitioned from CLOSED to OPEN");
            await redisClient.hSet(this.#windowDataKey, windowData);
            return res;
          } else {
            const failureCount = windowData.failureCount + 1;
            const noOfReq = windowData.numberOfReq + 1;
            windowData = { ...windowData, numberOfReq: noOfReq, failureCount };
            return res;
          }
        }
      }
    } else if (windowData.currState === this.#states.OPEN) {
      if (isWindowExpired) {
        windowData = {
          currState: this.#states.HALFOPEN,
          lastState: this.#states.OPEN,
          numberOfReq: 0,
          failureCount: 0,
          windowEndTime:
            Date.now() + this.#closedStateWindowTimeoutInSeconds * 1000,
        };
        await redisClient.hSet(this.#windowDataKey, windowData);
        console.log("Circuit transitioned from OPEN to HALF-OPEN");
        return "Circuit is half-open!";
      } else {
        return "Circuit is Open!";
      }
    } else {
      //this.#states.HALFOPEN
      if (isWindowExpired) {
        windowData = {
          currState: this.#states.OPEN,
          lastState: this.#states.HALFOPEN,
          numberOfReq: 0,
          failureCount: 0,
          windowEndTime: Date.now() + this.#timeOutInSeconds * 1000,
        };
        await redisClient.hSet(this.#windowDataKey, windowData);
        console.log("Circuit is now open!");
      } else {
        const res = await this.execute(...args);
        const noOfReq = windowData.numberOfReq + 1;
        const failureCount = windowData.failureCount + (res.success ? 0 : 1);
        if (this.#minNumberOfReqInHalfOpen >= noOfReq) {
          if (
            this.#successRateInHalfOpenRequired <=
            1 - failureCount / noOfReq
          ) {
            windowData = {
              currState: this.#states.CLOSED,
              lastState: this.#states.HALFOPEN,
              numberOfReq: 0,
              failureCount: 0,
              windowEndTime:
                Date.now() + this.#closedStateWindowTimeoutInSeconds * 1000,
            };
            console.log("Circuit is now CLOSED!");
          } else {
            windowData = { ...windowData, numberOfReq: noOfReq, failureCount };
          }
          await redisClient.hSet(this.#windowDataKey, windowData);
          return res;
        } else {
          if (res.success) {
            windowData = { ...windowData, numberOfReq: noOfReq };
          } else {
            windowData = { ...windowData, failureCount, numberOfReq: noOfReq };
          }
          await redisClient.hSet(this.#windowDataKey, windowData);
          return res;
        }
      }
    }
  }
}
