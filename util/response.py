def successResponse(data: any = None) -> dict[str, any]:
    if data != None:
        return {
            "status": 200,
            "data": data
        }
    
    else:
        return {
            "status": 200,
        }


def failedResponse(error: any):
    return {
        "status": 400,
        "error":{error}
    }