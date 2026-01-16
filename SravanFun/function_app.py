import azure.functions as func
import logging
import math

app = func.FunctionApp()


@app.route(route="numericalintegral", auth_level=func.AuthLevel.ANONYMOUS)
def numericalintegral(req: func.HttpRequest) -> func.HttpResponse:
    logging.info('Part 3 Simple Function processed a request.')

    # 1. Get inputs
    lower = req.params.get('lower')
    upper = req.params.get('upper')

    # 2. Validate inputs
    if not lower:
        lower = 0.0
    if not upper:
        upper = 3.14159

    try:
        lower = float(lower)
        upper = float(upper)
    except ValueError:
        return func.HttpResponse("Inputs must be numbers", status_code=400)

    # 3. Calculate Integral
    N = 1000000
    dx = (upper - lower) / N
    total = 0.0

    for i in range(N):
        x = lower + (i * dx)
        total += abs(math.sin(x)) * dx

    return func.HttpResponse(f"{total}", status_code=200)
